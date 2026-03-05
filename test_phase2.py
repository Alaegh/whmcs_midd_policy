#!/usr/bin/env python3
"""
OCI Reseller Middleware — Phase 2 Test Suite.

Tests the full provisioning pipeline in DRY_RUN mode:
  - Config loading
  - DB layer (claim, checkpoint, complete, fail, backoff)
  - State machine (5 steps)
  - Dispatch CLI
  - Worker end-to-end

Usage:
  cd /home/alaegh/middleware_python
  source venv/bin/activate
  python test_phase2.py             # Run all tests
  python test_phase2.py --cleanup   # Cleanup test data after
"""

import json
import os
import sys
import time
import subprocess
from pathlib import Path
from datetime import datetime, timedelta

# Force DRY_RUN before any imports
os.environ["OCI_DRY_RUN"] = "1"

sys.path.insert(0, str(Path(__file__).parent))

import pymysql
from config import (
    DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASS,
    PROVISION_STEPS, WORKER_MAX_ATTEMPTS, WORKER_BACKOFF_BASE,
)

# ═══════════════════════════════════════════════════════════════
# Test infrastructure
# ═══════════════════════════════════════════════════════════════

TEST_SERVICE_ID = 88888
PASS_COUNT = 0
FAIL_COUNT = 0
TESTS_RUN = []


def _conn():
    return pymysql.connect(
        host=DB_HOST, port=DB_PORT, user=DB_USER, password=DB_PASS,
        database=DB_NAME, charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor, autocommit=True,
    )


def _cleanup():
    """Remove all test data."""
    c = _conn()
    cur = c.cursor()
    for tbl in ['oci_jobs', 'oci_price_locks', 'oci_tenancies', 'oci_tenancy_state', 'oci_audit_log']:
        cur.execute(f"DELETE FROM {tbl} WHERE service_id = %s", (TEST_SERVICE_ID,))
    c.close()


def _insert_lock():
    """Insert a test price lock."""
    c = _conn()
    cur = c.cursor()
    cur.execute("""
        INSERT INTO oci_price_locks (service_id, client_id, markup_pct, purchased_total, resource_config, currency, locked_at)
        VALUES (%s, 42, 15.00, 500.00, %s, 'MAD', NOW())
    """, (TEST_SERVICE_ID, json.dumps({"skus": [{"sku": "B95399", "qty": 4, "unit_price": 125}]})))
    c.close()


def _insert_job(job_id, dedupe_key=None, attempt_count=0, max_attempts=5,
                status="PENDING", next_retry_at=None, current_step=None, step_data=None):
    """Insert a test job."""
    c = _conn()
    cur = c.cursor()
    payload = json.dumps({
        "command": "provision",
        "service_id": TEST_SERVICE_ID,
        "client_id": 42,
        "skus": [{"sku": "B95399", "quantity": 4}],
        "purchased_total": 500.00,
        "currency": "MAD",
    })
    cur.execute("""
        INSERT INTO oci_jobs (job_id, service_id, command, payload, status,
                              dedupe_key, attempt_count, max_attempts,
                              next_retry_at, current_step, step_data_json,
                              created_at, updated_at)
        VALUES (%s, %s, 'provision', %s, %s, %s, %s, %s, %s, %s, %s, NOW(), NOW())
    """, (job_id, TEST_SERVICE_ID, payload, status, dedupe_key,
          attempt_count, max_attempts, next_retry_at, current_step,
          json.dumps(step_data) if step_data else None))
    c.close()


def _get_job(job_id):
    c = _conn()
    cur = c.cursor()
    cur.execute("SELECT * FROM oci_jobs WHERE job_id = %s", (job_id,))
    row = cur.fetchone()
    c.close()
    return row


def ok(test_name, passed, detail=""):
    global PASS_COUNT, FAIL_COUNT
    TESTS_RUN.append(test_name)
    if passed:
        PASS_COUNT += 1
        print(f"  ✓ {test_name}")
    else:
        FAIL_COUNT += 1
        print(f"  ✗ {test_name} — {detail}")


# ═══════════════════════════════════════════════════════════════
# Test groups
# ═══════════════════════════════════════════════════════════════

def test_config():
    print("\n── Config ──")
    from config import DB_HOST, DB_NAME, PROVISION_STEPS, WORKER_ID, OCI_HOME_REGION
    ok("DB_HOST set", bool(DB_HOST), f"got: {DB_HOST!r}")
    ok("DB_NAME set", bool(DB_NAME), f"got: {DB_NAME!r}")
    ok("5 provision steps", len(PROVISION_STEPS) == 5, f"got: {len(PROVISION_STEPS)}")
    ok("WORKER_ID auto-generated", bool(WORKER_ID))
    ok("OCI_HOME_REGION", OCI_HOME_REGION == "eu-marseille-1", f"got: {OCI_HOME_REGION}")


def test_db_connection():
    print("\n── DB Connection ──")
    from database import get_connection
    try:
        conn = get_connection()
        ok("connect succeeds", True)
        conn.close()
    except Exception as e:
        ok("connect succeeds", False, str(e))


def test_oci_client_dryrun():
    print("\n── OCI Client DRY_RUN ──")
    from oci_client import DRY_RUN, create_child_tenancy, bootstrap_iam, apply_quotas, test_connection

    ok("DRY_RUN is True", DRY_RUN is True, f"got: {DRY_RUN}")

    result = create_child_tenancy("ocid1.test", "test-tenancy", "eu-marseille-1")
    ok("create_child_tenancy returns OCID", "dry-run" in result.get("tenancy_ocid", ""), str(result))

    iam = bootstrap_iam(result["tenancy_ocid"])
    ok("bootstrap_iam returns policies", len(iam.get("policies_created", [])) > 0)

    quotas = apply_quotas(result["tenancy_ocid"], [{"sku": "B95399", "quantity": 2}])
    ok("apply_quotas returns quotas", len(quotas.get("quotas_applied", [])) > 0)

    tc = test_connection()
    ok("test_connection dry_run", tc.get("mode") == "dry_run")


def test_claim_job():
    print("\n── Claim Job (atomic) ──")
    from database import claim_next_job

    _cleanup()
    _insert_lock()
    _insert_job("claim-test-001", dedupe_key="claim-dk-001")

    job = claim_next_job(command="provision")
    ok("job claimed", job is not None)
    ok("job_id matches", job and job.get("job_id") == "claim-test-001")
    ok("status is RUNNING", job and job.get("status") == "RUNNING")
    ok("attempt_count incremented", job and job.get("attempt_count") == 1)
    ok("claimed_by set", job and job.get("claimed_by") is not None)
    ok("payload parsed as dict", job and isinstance(job.get("payload"), dict))

    # Second claim should return None (job already taken)
    job2 = claim_next_job(command="provision")
    ok("no double-claim", job2 is None)

    _cleanup()


def test_claim_respects_backoff():
    print("\n── Claim respects backoff ──")
    from database import claim_next_job

    _cleanup()
    _insert_lock()
    # Job with next_retry_at in the future — should NOT be claimed
    future = (datetime.now() + timedelta(hours=1)).strftime("%Y-%m-%d %H:%M:%S")
    _insert_job("backoff-test-001", dedupe_key="backoff-dk-001",
                status="FAILED", attempt_count=1, next_retry_at=future)

    job = claim_next_job(command="provision")
    ok("future retry not claimed", job is None)

    # Job with next_retry_at in the past — SHOULD be claimed
    past = (datetime.now() - timedelta(minutes=5)).strftime("%Y-%m-%d %H:%M:%S")
    _insert_job("backoff-test-002", dedupe_key="backoff-dk-002",
                status="FAILED", attempt_count=1, next_retry_at=past)

    job2 = claim_next_job(command="provision")
    ok("past retry claimed", job2 is not None and job2.get("job_id") == "backoff-test-002")

    _cleanup()


def test_claim_skips_exhausted():
    print("\n── Claim skips exhausted jobs ──")
    from database import claim_next_job

    _cleanup()
    _insert_lock()
    # attempt_count >= max_attempts — should NOT be claimed
    _insert_job("exhaust-test-001", dedupe_key="exhaust-dk-001",
                status="FAILED", attempt_count=5, max_attempts=5)

    job = claim_next_job(command="provision")
    ok("exhausted job not claimed", job is None)

    _cleanup()


def test_checkpoint_and_complete():
    print("\n── Checkpoint & Complete ──")
    from database import claim_next_job, update_job_step, complete_job

    _cleanup()
    _insert_lock()
    _insert_job("ckpt-test-001", dedupe_key="ckpt-dk-001")

    job = claim_next_job(command="provision")
    ok("job claimed for checkpoint test", job is not None)

    # Checkpoint after step
    step_data = {"tenancy_ocid": "ocid1.test.ckpt", "completed_steps": ["VALIDATE_LOCK"]}
    updated = update_job_step(job["id"], "VALIDATE_LOCK_DONE", step_data)
    ok("checkpoint saved", updated)

    row = _get_job("ckpt-test-001")
    ok("current_step updated", row and row["current_step"] == "VALIDATE_LOCK_DONE")
    ok("step_data_json persisted", row and "tenancy_ocid" in (row.get("step_data_json") or ""))

    # Complete
    result = {"status": "success", "tenancy_ocid": "ocid1.test.ckpt"}
    completed = complete_job(job["id"], result, step_data)
    ok("job completed", completed)

    row2 = _get_job("ckpt-test-001")
    ok("status COMPLETED", row2 and row2["status"] == "COMPLETED")
    ok("current_step DONE", row2 and row2["current_step"] == "DONE")

    _cleanup()


def test_fail_with_backoff():
    print("\n── Fail with backoff ──")
    from database import claim_next_job, fail_job

    _cleanup()
    _insert_lock()
    _insert_job("fail-test-001", dedupe_key="fail-dk-001")

    job = claim_next_job(command="provision")
    ok("job claimed for fail test", job is not None)

    # Fail on attempt 1 — should go to FAILED with backoff
    new_status = fail_job(job["id"], "Test error", 1)
    ok("status returned FAILED", new_status == "FAILED")

    row = _get_job("fail-test-001")
    ok("DB status FAILED", row and row["status"] == "FAILED")
    ok("next_retry_at set", row and row["next_retry_at"] is not None)
    ok("claimed_by cleared", row and row["claimed_by"] is None)
    ok("last_error set", row and row["last_error"] == "Test error")

    _cleanup()


def test_fail_to_dead():
    print("\n── Fail to DEAD ──")
    from database import claim_next_job, fail_job

    _cleanup()
    _insert_lock()
    _insert_job("dead-test-001", dedupe_key="dead-dk-001", attempt_count=4, max_attempts=5)

    job = claim_next_job(command="provision")
    ok("job claimed for dead test", job is not None)

    # attempt_count is now 5 (4+1 from claim) — should go to DEAD
    new_status = fail_job(job["id"], "Final error", job["attempt_count"])
    ok("status returned DEAD", new_status == "DEAD")

    row = _get_job("dead-test-001")
    ok("DB status DEAD", row and row["status"] == "DEAD")

    _cleanup()


def test_provision_pipeline():
    print("\n── Provision Pipeline (DRY_RUN) ──")
    from database import claim_next_job
    from provisioning import run_provision_pipeline

    _cleanup()
    _insert_lock()
    _insert_job("pipe-test-001", dedupe_key="pipe-dk-001")

    job = claim_next_job(command="provision")
    ok("job claimed for pipeline", job is not None)

    step_data = run_provision_pipeline(job)

    ok("all 5 steps completed", len(step_data.get("completed_steps", [])) == 5,
       f"got: {step_data.get('completed_steps')}")
    ok("tenancy_ocid in step_data", "dry-run" in step_data.get("tenancy_ocid", ""))
    ok("iam_result present", step_data.get("iam_result") is not None)
    ok("quotas_result present", step_data.get("quotas_result") is not None)
    ok("finalized flag", step_data.get("finalized") is True)

    # Check DB side effects
    c = _conn()
    cur = c.cursor()
    cur.execute("SELECT * FROM oci_tenancies WHERE service_id = %s", (TEST_SERVICE_ID,))
    tenancy = cur.fetchone()
    ok("tenancy saved in DB", tenancy is not None)
    ok("tenancy_name correct", tenancy and tenancy["tenancy_name"] == f"oci-reseller-{TEST_SERVICE_ID}")

    cur.execute("SELECT state FROM oci_tenancy_state WHERE service_id = %s", (TEST_SERVICE_ID,))
    state = cur.fetchone()
    ok("tenancy state ACTIVE", state and state["state"] == "ACTIVE")

    cur.execute("SELECT COUNT(*) AS cnt FROM oci_audit_log WHERE service_id = %s", (TEST_SERVICE_ID,))
    audit = cur.fetchone()
    ok("audit logs created", audit and audit["cnt"] >= 3, f"got: {audit}")
    c.close()

    _cleanup()


def test_pipeline_resume():
    print("\n── Pipeline Resume (crash recovery) ──")
    from database import claim_next_job
    from provisioning import run_provision_pipeline

    _cleanup()
    _insert_lock()

    # Simulate a job that already completed first 2 steps
    partial_data = {
        "completed_steps": ["VALIDATE_LOCK", "CREATE_TENANCY"],
        "lock_id": 1,
        "lock_service_id": TEST_SERVICE_ID,
        "lock_purchased_total": 500.0,
        "lock_currency": "MAD",
        "tenancy_ocid": "ocid1.tenancy.oc1..dry-run-resumed",
        "tenancy_name": f"oci-reseller-{TEST_SERVICE_ID}",
        "home_region": "eu-marseille-1",
    }
    _insert_job("resume-test-001", dedupe_key="resume-dk-001",
                current_step="CREATE_TENANCY_DONE", step_data=partial_data)

    job = claim_next_job(command="provision")
    ok("job claimed for resume", job is not None)

    step_data = run_provision_pipeline(job)
    ok("5 steps in completed list", len(step_data.get("completed_steps", [])) == 5)
    ok("reused existing tenancy_ocid", step_data.get("tenancy_ocid") == "ocid1.tenancy.oc1..dry-run-resumed")
    ok("finalized", step_data.get("finalized") is True)

    _cleanup()


def test_dispatch_cli():
    print("\n── Dispatch CLI ──")
    venv_python = str(Path(__file__).parent / "venv" / "bin" / "python")
    daemon_path = str(Path(__file__).parent / "daemon.py")

    payload = json.dumps({"command": "provision", "service_id": TEST_SERVICE_ID})
    result = subprocess.run(
        [venv_python, daemon_path, "dispatch", payload],
        capture_output=True, text=True, timeout=10,
        env={**os.environ, "OCI_DRY_RUN": "1"},
    )
    ok("dispatch exit code 0", result.returncode == 0, f"stderr: {result.stderr[:200]}")

    try:
        resp = json.loads(result.stdout)
        ok("status queued", resp.get("status") == "queued")
        ok("job_id returned", bool(resp.get("job_id")))
        ok("service_id echoed", resp.get("service_id") == TEST_SERVICE_ID)
    except json.JSONDecodeError:
        ok("valid JSON output", False, f"stdout: {result.stdout[:200]}")


def test_audit_log():
    print("\n── Audit Log ──")
    from database import audit_log

    _cleanup()
    ok("audit insert", audit_log(
        service_id=TEST_SERVICE_ID,
        event_type="test_event",
        event_data={"foo": "bar"},
        actor="test_suite",
        tenancy_id="ocid1.test",
    ))

    c = _conn()
    cur = c.cursor()
    cur.execute("SELECT * FROM oci_audit_log WHERE service_id = %s AND event_type = 'test_event'", (TEST_SERVICE_ID,))
    row = cur.fetchone()
    ok("audit row exists", row is not None)
    ok("actor correct", row and row["actor"] == "test_suite")
    ok("tenancy_id saved", row and row["tenancy_id"] == "ocid1.test")
    c.close()

    _cleanup()


# ═══════════════════════════════════════════════════════════════
# Main
# ═══════════════════════════════════════════════════════════════

def main():
    print("=" * 60)
    print("  OCI Reseller Middleware — Phase 2 Test Suite")
    print(f"  DRY_RUN={os.environ.get('OCI_DRY_RUN', '?')}")
    print("=" * 60)

    _cleanup()

    test_config()
    test_db_connection()
    test_oci_client_dryrun()
    test_claim_job()
    test_claim_respects_backoff()
    test_claim_skips_exhausted()
    test_checkpoint_and_complete()
    test_fail_with_backoff()
    test_fail_to_dead()
    test_provision_pipeline()
    test_pipeline_resume()
    test_dispatch_cli()
    test_audit_log()

    if "--cleanup" in sys.argv:
        _cleanup()
        print("\n  [cleanup] Test data removed.")

    print("\n" + "=" * 60)
    print(f"  Results: {PASS_COUNT} passed, {FAIL_COUNT} failed, {PASS_COUNT + FAIL_COUNT} total")
    print("=" * 60)

    sys.exit(0 if FAIL_COUNT == 0 else 1)


if __name__ == "__main__":
    main()
