"""
OCI Reseller Middleware — Provisioning State Machine.

Each step is idempotent: if it already ran (check step_data), it skips.
This enables crash recovery — the worker resumes from the last checkpoint.

Steps:
  1. VALIDATE_LOCK   — verify price lock exists and is valid
  2. CREATE_TENANCY  — create child tenancy via OCI SDK
  3. BOOTSTRAP_IAM   — set up IAM policies & groups
  4. APPLY_QUOTAS    — apply resource quotas from SKUs
  5. FINALIZE        — save tenancy to DB, mark complete
"""

import logging
import time
from datetime import datetime, timezone
from typing import Dict, Any, Tuple

from database import (
    get_price_lock,
    update_job_step,
    save_tenancy,
    save_tenancy_state,
    mark_lock_provisioned,
    audit_log,
)
from oci_client import create_child_tenancy, bootstrap_iam, apply_quotas
from config import OCI_PARENT_TENANCY_OCID, OCI_HOME_REGION, PROVISION_STEPS

logger = logging.getLogger("middleware.provisioning")


class StepError(Exception):
    """Raised when a step fails and should be retried."""
    pass


class StepFatalError(Exception):
    """Raised when a step fails permanently (no retry)."""
    pass


def run_provision_pipeline(job: Dict[str, Any]) -> Dict[str, Any]:
    """
    Execute the provisioning state machine.

    Resumes from the last completed step (stored in step_data_json).
    Each step checkpoints its result before proceeding.

    Args:
        job: The claimed job dict from DB

    Returns:
        Final step_data with all OCIDs and results

    Raises:
        StepError: Retryable failure
        StepFatalError: Non-retryable failure
    """
    job_id = job["id"]
    job_db_id = job["id"]
    payload = job.get("payload") or {}
    step_data = job.get("step_data_json") or {}

    service_id = payload.get("service_id") or job.get("service_id")
    client_id = payload.get("client_id")
    skus = payload.get("skus", [])  # Payload skus (convenience; DB lock is source of truth)

    if not service_id:
        raise StepFatalError("No service_id in job payload")

    # Determine which step to resume from
    completed_steps = step_data.get("completed_steps", [])
    # Per-step detailed proofs: {STEP_NAME: {started_at, completed_at, ...}}
    step_proofs = step_data.get("step_proofs", {})

    for step_name in PROVISION_STEPS:
        if step_name in completed_steps:
            logger.info(f"Job {job_id}: Skipping {step_name} (already done)")
            continue

        logger.info(f"Job {job_id}: Executing step {step_name}")
        step_started = datetime.now(timezone.utc).isoformat()
        update_job_step(job_db_id, step_name, step_data)

        try:
            if step_name == "VALIDATE_LOCK":
                step_data = _step_validate_lock(service_id, skus, step_data)

            elif step_name == "CREATE_TENANCY":
                step_data = _step_create_tenancy(service_id, client_id, step_data)

            elif step_name == "BOOTSTRAP_IAM":
                step_data = _step_bootstrap_iam(step_data)

            elif step_name == "APPLY_QUOTAS":
                step_data = _step_apply_quotas(skus, step_data)

            elif step_name == "FINALIZE":
                step_data = _step_finalize(
                    service_id, client_id, job.get("job_id", ""), step_data
                )

            # Record step proof with timestamps
            step_completed = datetime.now(timezone.utc).isoformat()
            proof = {
                "started_at": step_started,
                "completed_at": step_completed,
            }
            # Add step-specific proof data
            if step_name == "VALIDATE_LOCK":
                proof["lock_id"] = step_data.get("lock_id")
                proof["purchased_total_minor"] = step_data.get("lock_purchased_total_minor")
            elif step_name == "CREATE_TENANCY":
                proof["tenancy_ocid"] = step_data.get("tenancy_ocid")
                proof["tenancy_name"] = step_data.get("tenancy_name")
                proof["home_region"] = step_data.get("home_region")
            elif step_name == "BOOTSTRAP_IAM":
                proof["iam_result"] = step_data.get("iam_result")
            elif step_name == "APPLY_QUOTAS":
                proof["quotas_result"] = step_data.get("quotas_result")
            elif step_name == "FINALIZE":
                proof["finalized"] = step_data.get("finalized", False)
                proof["lock_id"] = step_data.get("lock_id")

            step_proofs[step_name] = proof
            step_data["step_proofs"] = step_proofs

            # Mark step as completed and checkpoint
            completed_steps.append(step_name)
            step_data["completed_steps"] = completed_steps
            update_job_step(job_db_id, step_name + "_DONE", step_data)

            logger.info(f"Job {job_id}: Step {step_name} completed")

        except StepFatalError:
            # Record failure proof
            step_proofs[step_name] = {
                "started_at": step_started,
                "failed_at": datetime.now(timezone.utc).isoformat(),
                "fatal": True,
            }
            step_data["step_proofs"] = step_proofs
            raise
        except Exception as e:
            # Record failure proof
            step_proofs[step_name] = {
                "started_at": step_started,
                "failed_at": datetime.now(timezone.utc).isoformat(),
                "error": str(e),
                "retry_count": step_data.get("_retry_count_" + step_name, 0) + 1,
            }
            step_data["step_proofs"] = step_proofs
            step_data["_retry_count_" + step_name] = step_proofs[step_name]["retry_count"]

            # Checkpoint the failure — step_data is preserved for retry
            step_data["last_failed_step"] = step_name
            step_data["last_step_error"] = str(e)
            step_data["last_failed_at"] = datetime.now(timezone.utc).isoformat()
            update_job_step(job_db_id, step_name + "_FAILED", step_data)
            raise StepError(f"Step {step_name} failed: {e}") from e

    return step_data


# ═══════════════════════════════════════════════════════════════
# Individual steps
# ═══════════════════════════════════════════════════════════════

def _step_validate_lock(service_id: int, skus: list, step_data: Dict) -> Dict:
    """
    Step 1: Verify the price lock exists in DB and is valid.
    Also checks lock hasn't been provisioned already (double-dedup).
    """
    lock = get_price_lock(service_id)

    if not lock:
        raise StepFatalError(f"No price lock found for service_id={service_id}")

    # Double-dedup: if lock.provisioned_at is set, someone already provisioned this
    if lock.get("provisioned_at"):
        raise StepFatalError(
            f"Lock {lock['id']} for service_id={service_id} already provisioned "
            f"at {lock['provisioned_at']} — aborting to prevent double-provisioning"
        )

    step_data["lock_id"] = lock["id"]
    step_data["lock_service_id"] = lock["service_id"]
    step_data["lock_purchased_total"] = float(lock.get("purchased_total", 0))
    step_data["lock_purchased_total_minor"] = int(lock.get("purchased_total_minor", 0))
    step_data["lock_currency"] = lock.get("currency", "MAD")

    # Re-read SKUs from lock's resource_config (DB is source of truth, not payload)
    resource_config = lock.get("resource_config")
    if resource_config and isinstance(resource_config, dict):
        lock_skus = []
        configs = resource_config.get("configurations", [])
        for cfg in configs:
            for item in cfg.get("items", []):
                lock_skus.append({
                    "sku": item.get("sku", ""),
                    "display_name": item.get("display_name", ""),
                    "category": item.get("category", ""),
                    "quantity": int(item.get("quantity", 1)),
                    "unit_price": float(item.get("unit_price", 0)),
                    "subtotal": float(item.get("subtotal", 0)),
                })
        if not lock_skus and resource_config.get("items"):
            for item in resource_config["items"]:
                lock_skus.append({
                    "sku": item.get("sku", ""),
                    "display_name": item.get("display_name", ""),
                    "category": item.get("category", ""),
                    "quantity": int(item.get("quantity", 1)),
                    "unit_price": float(item.get("unit_price", 0)),
                    "subtotal": float(item.get("subtotal", 0)),
                })
        if lock_skus:
            step_data["lock_skus"] = lock_skus

    audit_log(
        service_id=service_id,
        event_type="provision_lock_validated",
        event_data={
            "lock_id": lock["id"],
            "skus_count": len(step_data.get("lock_skus", skus)),
            "purchased_total_minor": step_data.get("lock_purchased_total_minor", 0),
        },
        actor="worker",
    )

    return step_data


def _step_create_tenancy(service_id: int, client_id: int, step_data: Dict) -> Dict:
    """
    Step 2: Create child tenancy via OCI SDK.

    Idempotent: if tenancy_ocid already in step_data, skip creation.
    """
    # Check if we already created it (crash recovery)
    if step_data.get("tenancy_ocid"):
        logger.info(f"Tenancy already created: {step_data['tenancy_ocid']} — skipping")
        return step_data

    tenancy_name = f"oci-reseller-{service_id}"

    result = create_child_tenancy(
        parent_tenancy_ocid=OCI_PARENT_TENANCY_OCID,
        tenancy_name=tenancy_name,
        home_region=OCI_HOME_REGION,
    )

    step_data["tenancy_ocid"] = result["tenancy_ocid"]
    step_data["tenancy_name"] = result["tenancy_name"]
    step_data["home_region"] = result["home_region"]

    audit_log(
        service_id=service_id,
        event_type="tenancy_created",
        event_data=result,
        actor="worker",
        tenancy_id=result["tenancy_ocid"],
    )

    return step_data


def _step_bootstrap_iam(step_data: Dict) -> Dict:
    """
    Step 3: Set up IAM in the child tenancy.

    Idempotent: if iam_result already in step_data, skip.
    """
    if step_data.get("iam_result"):
        logger.info("IAM already bootstrapped — skipping")
        return step_data

    tenancy_ocid = step_data.get("tenancy_ocid")
    if not tenancy_ocid:
        raise StepError("Cannot bootstrap IAM: no tenancy_ocid in step_data")

    result = bootstrap_iam(tenancy_ocid)
    step_data["iam_result"] = result

    return step_data


def _step_apply_quotas(skus: list, step_data: Dict) -> Dict:
    """
    Step 4: Apply resource quotas based on purchased SKUs.
    Uses lock_skus (from DB) as source of truth, falls back to payload skus.

    Idempotent: if quotas_result already in step_data, skip.
    """
    if step_data.get("quotas_result"):
        logger.info("Quotas already applied — skipping")
        return step_data

    tenancy_ocid = step_data.get("tenancy_ocid")
    if not tenancy_ocid:
        raise StepError("Cannot apply quotas: no tenancy_ocid in step_data")

    # Prefer lock_skus from DB (validated source of truth)
    effective_skus = step_data.get("lock_skus", skus)

    result = apply_quotas(tenancy_ocid, effective_skus)
    step_data["quotas_result"] = result

    return step_data


def _step_finalize(service_id: int, client_id: int, job_id: str, step_data: Dict) -> Dict:
    """
    Step 5: Save tenancy to DB tables, mark lock as provisioned, and set state ACTIVE.
    """
    tenancy_ocid = step_data.get("tenancy_ocid")
    tenancy_name = step_data.get("tenancy_name")
    home_region = step_data.get("home_region")

    if not tenancy_ocid:
        raise StepError("Cannot finalize: no tenancy_ocid")

    # Save to oci_tenancies
    save_tenancy(
        service_id=service_id,
        client_id=client_id or 0,
        tenancy_ocid=tenancy_ocid,
        tenancy_name=tenancy_name or "",
        home_region=home_region or "",
        job_id=job_id,
    )

    # Mark the price lock as provisioned (double-dedup marker)
    lock_id = step_data.get("lock_id")
    if lock_id:
        mark_lock_provisioned(lock_id, tenancy_ocid)

    # Set initial state to ACTIVE
    save_tenancy_state(tenancy_ocid, service_id, "ACTIVE")

    # Final audit
    audit_log(
        service_id=service_id,
        event_type="tenancy_provisioned",
        event_data={
            "tenancy_ocid": tenancy_ocid,
            "tenancy_name": tenancy_name,
            "home_region": home_region,
            "lock_id": lock_id,
            "steps_completed": step_data.get("completed_steps", []),
        },
        actor="worker",
        tenancy_id=tenancy_ocid,
    )

    step_data["finalized"] = True
    return step_data
