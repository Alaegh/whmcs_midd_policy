#!/usr/bin/env python3
"""
OCI Reseller Middleware — Main daemon.

Two modes of operation:
  1. `daemon.py worker`   — Long-running poller that claims and executes jobs
  2. `daemon.py dispatch` — CLI mode called by WHMCS PHP to enqueue a job

Usage:
  python daemon.py worker              # Start the worker daemon
  python daemon.py dispatch '{"command":"provision","service_id":42,...}'
"""

import json
import logging
import os
import signal
import sys
import time
import uuid
from pathlib import Path

# Add project root to path
sys.path.insert(0, str(Path(__file__).parent))

from config import (
    WORKER_POLL_INTERVAL,
    WORKER_ID,
    LOG_LEVEL,
    LOG_FILE,
)
from database import claim_next_job, complete_job, fail_job, audit_log
from provisioning import run_provision_pipeline, StepError, StepFatalError

# ═══════════════════════════════════════════════════════════════
# Logging setup
# ═══════════════════════════════════════════════════════════════

def setup_logging():
    """Configure logging to file + stderr."""
    log_dir = Path(__file__).parent / "logs"
    log_dir.mkdir(exist_ok=True)
    
    log_file = Path(__file__).parent / LOG_FILE
    log_file.parent.mkdir(parents=True, exist_ok=True)
    
    fmt = logging.Formatter(
        "%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    
    # File handler
    fh = logging.FileHandler(str(log_file))
    fh.setFormatter(fmt)
    
    # Stderr handler
    sh = logging.StreamHandler(sys.stderr)
    sh.setFormatter(fmt)
    
    root = logging.getLogger()
    root.setLevel(getattr(logging, LOG_LEVEL, logging.INFO))
    root.addHandler(fh)
    root.addHandler(sh)


logger = logging.getLogger("middleware.daemon")


# ═══════════════════════════════════════════════════════════════
# Worker mode — long-running poller
# ═══════════════════════════════════════════════════════════════

_shutdown = False

def _signal_handler(sig, frame):
    global _shutdown
    logger.info(f"Received signal {sig}, shutting down gracefully...")
    _shutdown = True

def worker_loop():
    """
    Main worker loop:
      1. Claim next PENDING/FAILED job (atomic)
      2. Run the provisioning state machine
      3. Mark COMPLETED or FAILED (with backoff)
      4. Sleep and repeat
    """
    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)
    
    logger.info(f"Worker started: id={WORKER_ID}, poll_interval={WORKER_POLL_INTERVAL}s")
    
    while not _shutdown:
        try:
            job = claim_next_job(command="provision")
            
            if not job:
                # No jobs — sleep and retry
                time.sleep(WORKER_POLL_INTERVAL)
                continue
            
            job_id = job["id"]
            job_uuid = job.get("job_id", "?")
            service_id = job.get("service_id")
            attempt = job.get("attempt_count", 1)
            
            logger.info(
                f"Processing job {job_uuid} (db_id={job_id}, "
                f"service={service_id}, attempt={attempt})"
            )
            
            try:
                # Run the state machine
                step_data = run_provision_pipeline(job)
                
                # Success!
                result = {
                    "status": "success",
                    "tenancy_ocid": step_data.get("tenancy_ocid"),
                    "tenancy_name": step_data.get("tenancy_name"),
                }
                complete_job(job_id, result, step_data)
                
                logger.info(
                    f"Job {job_uuid} COMPLETED: tenancy={step_data.get('tenancy_ocid')}"
                )
                
            except StepFatalError as e:
                # Fatal — move directly to DEAD (no retry)
                logger.error(f"Job {job_uuid} FATAL: {e}")
                fail_job(job_id, str(e), 999)  # Force DEAD by exceeding max_attempts
                
                audit_log(
                    service_id=service_id or 0,
                    event_type="provision_fatal_error",
                    event_data={"job_id": job_uuid, "error": str(e)},
                    actor="worker",
                )
                
            except StepError as e:
                # Retryable — mark FAILED with backoff
                logger.warning(f"Job {job_uuid} FAILED (retryable): {e}")
                new_status = fail_job(job_id, str(e), attempt)
                
                if new_status == "DEAD":
                    audit_log(
                        service_id=service_id or 0,
                        event_type="provision_dead",
                        event_data={"job_id": job_uuid, "error": str(e), "attempts": attempt},
                        actor="worker",
                    )
                    
            except Exception as e:
                # Unexpected error — treat as retryable
                logger.exception(f"Job {job_uuid} unexpected error: {e}")
                fail_job(job_id, f"Unexpected: {e}", attempt)
                
        except KeyboardInterrupt:
            break
        except Exception as e:
            # Error in the loop itself (DB connection, etc.)
            logger.exception(f"Worker loop error: {e}")
            time.sleep(WORKER_POLL_INTERVAL * 2)
    
    logger.info("Worker stopped.")


# ═══════════════════════════════════════════════════════════════
# Dispatch mode — called by WHMCS PHP via CLI
# ═══════════════════════════════════════════════════════════════

def dispatch_command(payload_json: str):
    """
    Handle a dispatch request from WHMCS PHP.
    
    PHP calls: python daemon.py dispatch '{"command":"provision",...}'
    
    This function:
      1. Parses the payload
      2. Generates a unique job_id
      3. Returns JSON to stdout for PHP to parse
    
    The actual job insertion is done by PHP (oci_reseller_dispatch).
    The worker picks it up later via polling.
    """
    try:
        payload = json.loads(payload_json)
    except json.JSONDecodeError as e:
        print(json.dumps({"status": "error", "error": f"Invalid JSON: {e}"}))
        return
    
    command = payload.get("command", "unknown")
    service_id = payload.get("service_id")
    
    # Generate unique job ID
    job_id = f"{command}-{service_id or 'x'}-{uuid.uuid4().hex[:12]}"
    
    logger.info(f"Dispatch: command={command}, service_id={service_id}, job_id={job_id}")
    
    # Return the job_id so PHP can insert it into oci_jobs
    print(json.dumps({
        "status": "queued",
        "job_id": job_id,
        "command": command,
        "service_id": service_id,
    }))


# ═══════════════════════════════════════════════════════════════
# Main entry point
# ═══════════════════════════════════════════════════════════════

def main():
    setup_logging()
    
    if len(sys.argv) < 2:
        print("Usage: daemon.py {worker|dispatch} [payload_json]", file=sys.stderr)
        sys.exit(1)
    
    mode = sys.argv[1]
    
    if mode == "worker":
        worker_loop()
        
    elif mode == "dispatch":
        if len(sys.argv) < 3:
            print(json.dumps({"status": "error", "error": "Missing payload argument"}))
            sys.exit(1)
        dispatch_command(sys.argv[2])
        
    elif mode == "test":
        # Quick health check
        from oci_client import test_connection
        result = test_connection()
        print(json.dumps(result, indent=2))
        
    else:
        print(f"Unknown mode: {mode}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
