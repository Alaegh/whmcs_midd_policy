"""
OCI Reseller Middleware — Database access layer.

Uses PyMySQL for direct MySQL/MariaDB access.
All functions use short-lived connections to avoid stale state.
"""

import json
import logging
import pymysql
import pymysql.cursors
from datetime import datetime, timedelta
from typing import Optional, Dict, Any, List

from config import (
    DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASS,
    WORKER_ID, WORKER_MAX_ATTEMPTS, WORKER_BACKOFF_BASE,
)

logger = logging.getLogger("middleware.db")


def get_connection() -> pymysql.Connection:
    """Create a new database connection."""
    return pymysql.connect(
        host=DB_HOST,
        port=DB_PORT,
        user=DB_USER,
        password=DB_PASS,
        database=DB_NAME,
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=False,
    )


# ═══════════════════════════════════════════════════════════════
# Job claiming (atomic)
# ═══════════════════════════════════════════════════════════════

def claim_next_job(command: str = "provision") -> Optional[Dict[str, Any]]:
    """
    Atomically claim the next PENDING job.

    Uses UPDATE ... LIMIT 1 with worker ID to prevent double-processing.
    Only claims jobs where next_retry_at is NULL or in the past.

    Returns the claimed job dict, or None if no jobs available.
    """
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            # Atomic claim: UPDATE then SELECT
            cur.execute("""
                UPDATE oci_jobs
                SET status = 'RUNNING',
                    claimed_by = %s,
                    claimed_at = NOW(),
                    attempt_count = attempt_count + 1,
                    updated_at = NOW()
                WHERE status IN ('PENDING', 'FAILED')
                  AND command = %s
                  AND (next_retry_at IS NULL OR next_retry_at <= NOW())
                  AND attempt_count < max_attempts
                ORDER BY created_at ASC
                LIMIT 1
            """, (WORKER_ID, command))

            if cur.rowcount == 0:
                conn.commit()
                return None

            # Fetch the job we just claimed
            cur.execute("""
                SELECT * FROM oci_jobs
                WHERE claimed_by = %s AND status = 'RUNNING' AND command = %s
                ORDER BY claimed_at DESC
                LIMIT 1
            """, (WORKER_ID, command))

            job = cur.fetchone()
            conn.commit()

            if job:
                # Parse JSON fields
                if job.get("payload") and isinstance(job["payload"], str):
                    try:
                        job["payload"] = json.loads(job["payload"])
                    except json.JSONDecodeError:
                        pass
                if job.get("step_data_json") and isinstance(job["step_data_json"], str):
                    try:
                        job["step_data_json"] = json.loads(job["step_data_json"])
                    except json.JSONDecodeError:
                        job["step_data_json"] = {}
                if not job.get("step_data_json"):
                    job["step_data_json"] = {}

            return job

    except Exception as e:
        conn.rollback()
        logger.error(f"Failed to claim job: {e}")
        return None
    finally:
        conn.close()


# ═══════════════════════════════════════════════════════════════
# Job updates (checkpoint / complete / fail / dead)
# ═══════════════════════════════════════════════════════════════

def update_job_step(job_id: int, step: str, step_data: Dict[str, Any]) -> bool:
    """
    Checkpoint: save current step and intermediate data (e.g., OCIDs).
    Called after each successful step to enable crash recovery.
    """
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE oci_jobs
                SET current_step = %s,
                    step_data_json = %s,
                    updated_at = NOW()
                WHERE id = %s AND status = 'RUNNING'
            """, (step, json.dumps(step_data), job_id))
            conn.commit()
            return cur.rowcount > 0
    except Exception as e:
        conn.rollback()
        logger.error(f"Failed to update step for job {job_id}: {e}")
        return False
    finally:
        conn.close()


def complete_job(job_id: int, result: Dict[str, Any], step_data: Dict[str, Any]) -> bool:
    """Mark job as COMPLETED with final result."""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE oci_jobs
                SET status = 'COMPLETED',
                    current_step = 'DONE',
                    result = %s,
                    step_data_json = %s,
                    error = NULL,
                    last_error = NULL,
                    updated_at = NOW()
                WHERE id = %s AND status = 'RUNNING'
            """, (json.dumps(result), json.dumps(step_data), job_id))
            conn.commit()
            return cur.rowcount > 0
    except Exception as e:
        conn.rollback()
        logger.error(f"Failed to complete job {job_id}: {e}")
        return False
    finally:
        conn.close()


def fail_job(job_id: int, error_msg: str, attempt_count: int) -> str:
    """
    Mark job as FAILED with backoff, or DEAD if max attempts reached.

    Returns the new status: 'FAILED' (will retry) or 'DEAD' (gave up).
    """
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            # Check if we've exhausted retries
            if attempt_count >= WORKER_MAX_ATTEMPTS:
                cur.execute("""
                    UPDATE oci_jobs
                    SET status = 'DEAD',
                        error = %s,
                        last_error = %s,
                        updated_at = NOW()
                    WHERE id = %s
                """, (error_msg, error_msg, job_id))
                conn.commit()
                logger.error(f"Job {job_id} moved to DEAD after {attempt_count} attempts: {error_msg}")
                return "DEAD"
            else:
                # Exponential backoff: base * 2^(attempt-1)
                backoff_seconds = WORKER_BACKOFF_BASE * (2 ** (attempt_count - 1))
                next_retry = datetime.now() + timedelta(seconds=backoff_seconds)

                cur.execute("""
                    UPDATE oci_jobs
                    SET status = 'FAILED',
                        error = %s,
                        last_error = %s,
                        next_retry_at = %s,
                        claimed_by = NULL,
                        claimed_at = NULL,
                        updated_at = NOW()
                    WHERE id = %s
                """, (error_msg, error_msg, next_retry, job_id))
                conn.commit()
                logger.warning(f"Job {job_id} FAILED (attempt {attempt_count}/{WORKER_MAX_ATTEMPTS}), "
                             f"retry at {next_retry} ({backoff_seconds}s backoff): {error_msg}")
                return "FAILED"
    except Exception as e:
        conn.rollback()
        logger.error(f"Failed to update job {job_id} status: {e}")
        return "FAILED"
    finally:
        conn.close()


# ═══════════════════════════════════════════════════════════════
# Price lock validation
# ═══════════════════════════════════════════════════════════════

def get_price_lock(service_id: int) -> Optional[Dict[str, Any]]:
    """Fetch the price lock for a service."""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT * FROM oci_price_locks WHERE service_id = %s LIMIT 1
            """, (service_id,))
            lock = cur.fetchone()
            if lock and lock.get("resource_config") and isinstance(lock["resource_config"], str):
                try:
                    lock["resource_config"] = json.loads(lock["resource_config"])
                except json.JSONDecodeError:
                    pass
            return lock
    finally:
        conn.close()


def mark_lock_provisioned(lock_id: int, tenancy_ocid: str) -> bool:
    """
    Mark a price lock as provisioned (double-dedup marker).
    Sets provisioned_at to NOW(). Idempotent.
    """
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE oci_price_locks
                SET provisioned_at = NOW()
                WHERE id = %s AND provisioned_at IS NULL
            """, (lock_id,))
            conn.commit()
            updated = cur.rowcount > 0
            if updated:
                logger.info(f"Lock {lock_id} marked as provisioned (tenancy={tenancy_ocid})")
            return updated
    except Exception as e:
        conn.rollback()
        logger.error(f"Failed to mark lock {lock_id} as provisioned: {e}")
        return False
    finally:
        conn.close()


# ═══════════════════════════════════════════════════════════════
# Tenancy management
# ═══════════════════════════════════════════════════════════════

def save_tenancy(service_id: int, client_id: int, tenancy_ocid: str,
                 tenancy_name: str, home_region: str, job_id: str) -> bool:
    """Insert or update tenancy record."""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            # Upsert: try insert, update on duplicate
            cur.execute("""
                INSERT INTO oci_tenancies
                    (service_id, client_id, tenancy_ocid, tenancy_name, home_region, provisioning_job, created_at, updated_at)
                VALUES (%s, %s, %s, %s, %s, %s, NOW(), NOW())
                ON DUPLICATE KEY UPDATE
                    tenancy_ocid = VALUES(tenancy_ocid),
                    tenancy_name = VALUES(tenancy_name),
                    home_region = VALUES(home_region),
                    provisioning_job = VALUES(provisioning_job),
                    updated_at = NOW()
            """, (service_id, client_id, tenancy_ocid, tenancy_name, home_region, job_id))
            conn.commit()
            return True
    except Exception as e:
        conn.rollback()
        logger.error(f"Failed to save tenancy for service {service_id}: {e}")
        return False
    finally:
        conn.close()


def save_tenancy_state(tenancy_ocid: str, service_id: int, state: str = "ACTIVE") -> bool:
    """Insert or update tenancy state."""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO oci_tenancy_state (tenancy_id, service_id, state, state_entered_at, updated_at)
                VALUES (%s, %s, %s, NOW(), NOW())
                ON DUPLICATE KEY UPDATE
                    state = VALUES(state),
                    state_entered_at = NOW(),
                    updated_at = NOW()
            """, (tenancy_ocid, service_id, state))
            conn.commit()
            return True
    except Exception as e:
        conn.rollback()
        logger.error(f"Failed to save tenancy state for {tenancy_ocid}: {e}")
        return False
    finally:
        conn.close()


# ═══════════════════════════════════════════════════════════════
# Audit log
# ═══════════════════════════════════════════════════════════════

def audit_log(service_id: int, event_type: str, event_data: Dict[str, Any],
              actor: str = "worker", tenancy_id: str = None) -> bool:
    """Insert an audit log entry."""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO oci_audit_log (tenancy_id, service_id, event_type, event_data, actor, created_at)
                VALUES (%s, %s, %s, %s, %s, NOW())
            """, (tenancy_id, service_id, event_type, json.dumps(event_data), actor))
            conn.commit()
            return True
    except Exception as e:
        conn.rollback()
        logger.error(f"Audit log failed: {e}")
        return False
    finally:
        conn.close()
