"""
OCI Reseller Middleware — Configuration loader.

Reads from .env file and provides typed config values.
"""

import os
import socket
import uuid
from pathlib import Path
from dotenv import load_dotenv

# Load .env from the project root
_env_path = Path(__file__).parent / ".env"
load_dotenv(_env_path)


def _get(key: str, default: str = "") -> str:
    return os.getenv(key, default).strip()


def _int(key: str, default: int = 0) -> int:
    val = _get(key, str(default))
    return int(val) if val else default


# ── Database ─────────────────────────────────────────────────
DB_HOST = _get("DB_HOST", "localhost")
DB_PORT = _int("DB_PORT", 3306)
DB_NAME = _get("DB_NAME")
DB_USER = _get("DB_USER")
DB_PASS = _get("DB_PASS")

# ── OCI SDK ──────────────────────────────────────────────────
OCI_CONFIG_FILE = _get("OCI_CONFIG_FILE", "~/.oci/config")
OCI_CONFIG_PROFILE = _get("OCI_CONFIG_PROFILE", "DEFAULT")
OCI_PARENT_TENANCY_OCID = _get("OCI_PARENT_TENANCY_OCID")
OCI_PARENT_COMPARTMENT_OCID = _get("OCI_PARENT_COMPARTMENT_OCID")
OCI_HOME_REGION = _get("OCI_HOME_REGION", "eu-marseille-1")

# ── Worker ───────────────────────────────────────────────────
WORKER_POLL_INTERVAL = _int("WORKER_POLL_INTERVAL", 5)
WORKER_CONCURRENCY = _int("WORKER_CONCURRENCY", 1)
WORKER_MAX_ATTEMPTS = _int("WORKER_MAX_ATTEMPTS", 5)
WORKER_BACKOFF_BASE = _int("WORKER_BACKOFF_BASE", 30)

# Unique worker ID for claim ownership
WORKER_ID = _get("WORKER_ID") or f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}"

# ── Logging ──────────────────────────────────────────────────
LOG_LEVEL = _get("LOG_LEVEL", "INFO")
LOG_FILE = _get("LOG_FILE", "logs/middleware.log")

# ── Provisioning steps ───────────────────────────────────────
# Ordered list of provisioning steps in the state machine
PROVISION_STEPS = [
    "VALIDATE_LOCK",
    "CREATE_TENANCY",
    "BOOTSTRAP_IAM",
    "APPLY_QUOTAS",
    "FINALIZE",
]
