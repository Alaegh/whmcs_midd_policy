"""
OCI Reseller Middleware — OCI SDK wrapper.

Encapsulates all OCI API calls. Returns OCIDs and results.
In development/test mode, can operate in DRY_RUN mode.
"""

import logging
import os
from typing import Dict, Any, Optional

logger = logging.getLogger("middleware.oci_client")

# Set DRY_RUN=1 in .env to simulate OCI calls without actually making them
DRY_RUN = os.getenv("OCI_DRY_RUN", "0") == "1"


def _get_oci_config():
    """Load OCI SDK config. Returns None in DRY_RUN mode."""
    if DRY_RUN:
        return None

    try:
        import oci
        from config import OCI_CONFIG_FILE, OCI_CONFIG_PROFILE
        config = oci.config.from_file(OCI_CONFIG_FILE, OCI_CONFIG_PROFILE)
        oci.config.validate_config(config)
        return config
    except Exception as e:
        logger.error(f"Failed to load OCI config: {e}")
        raise


def create_child_tenancy(
    parent_tenancy_ocid: str,
    tenancy_name: str,
    home_region: str,
    admin_email: str = None,
) -> Dict[str, Any]:
    """
    Create a child tenancy under the parent.

    Returns: {tenancy_ocid, tenancy_name, home_region}
    """
    if DRY_RUN:
        import uuid
        fake_ocid = f"ocid1.tenancy.oc1..dry-run-{uuid.uuid4().hex[:16]}"
        logger.info(f"[DRY_RUN] create_child_tenancy: {tenancy_name} -> {fake_ocid}")
        return {
            "tenancy_ocid": fake_ocid,
            "tenancy_name": tenancy_name,
            "home_region": home_region,
        }

    try:
        import oci
        config = _get_oci_config()

        # Organization client for child tenancy creation
        org_client = oci.tenant_manager_control_plane.OrganizationClient(config)

        create_details = oci.tenant_manager_control_plane.models.CreateChildTenancyDetails(
            compartment_id=parent_tenancy_ocid,
            tenancy_name=tenancy_name,
            home_region=home_region,
            admin_email=admin_email,
        )

        response = org_client.create_child_tenancy(create_details)
        work_request_id = response.headers.get("opc-work-request-id")

        logger.info(f"Child tenancy creation started: {tenancy_name}, work_request={work_request_id}")

        # Wait for work request to complete
        if work_request_id:
            oci.wait_until(
                org_client,
                org_client.get_work_request(work_request_id),
                'status',
                'SUCCEEDED',
                max_wait_seconds=600,
                max_interval_seconds=30,
            )

        # Get the created tenancy OCID from work request resources
        wr = org_client.get_work_request(work_request_id).data
        tenancy_ocid = None
        for resource in (wr.resources or []):
            if resource.entity_type == "tenancy":
                tenancy_ocid = resource.identifier
                break

        if not tenancy_ocid:
            raise RuntimeError(f"Tenancy OCID not found in work request {work_request_id}")

        return {
            "tenancy_ocid": tenancy_ocid,
            "tenancy_name": tenancy_name,
            "home_region": home_region,
        }

    except Exception as e:
        logger.error(f"create_child_tenancy failed: {e}")
        raise


def bootstrap_iam(tenancy_ocid: str, admin_email: str = None) -> Dict[str, Any]:
    """
    Set up IAM policies in the child tenancy.

    Returns: {policies_created: [...], groups_created: [...]}
    """
    if DRY_RUN:
        logger.info(f"[DRY_RUN] bootstrap_iam for {tenancy_ocid}")
        return {
            "policies_created": ["admin-policy", "usage-policy"],
            "groups_created": ["Administrators", "ReadOnly"],
        }

    try:
        import oci
        config = _get_oci_config()
        identity_client = oci.identity.IdentityClient(config)

        # Create admin group
        group_response = identity_client.create_group(
            oci.identity.models.CreateGroupDetails(
                compartment_id=tenancy_ocid,
                name="Administrators",
                description="Full admin access",
            )
        )
        admin_group_ocid = group_response.data.id

        # Create admin policy
        policy_response = identity_client.create_policy(
            oci.identity.models.CreatePolicyDetails(
                compartment_id=tenancy_ocid,
                name="admin-policy",
                description="Admin full access",
                statements=["Allow group Administrators to manage all-resources in tenancy"],
            )
        )

        return {
            "policies_created": [policy_response.data.id],
            "groups_created": [admin_group_ocid],
        }

    except Exception as e:
        logger.error(f"bootstrap_iam failed for {tenancy_ocid}: {e}")
        raise


def apply_quotas(tenancy_ocid: str, skus: list) -> Dict[str, Any]:
    """
    Apply resource quotas based on purchased SKUs.

    Returns: {quotas_applied: [...]}
    """
    if DRY_RUN:
        quota_names = [f"quota-{s['sku']}" for s in skus[:5]]
        logger.info(f"[DRY_RUN] apply_quotas for {tenancy_ocid}: {len(skus)} SKUs")
        return {"quotas_applied": quota_names}

    try:
        import oci
        config = _get_oci_config()
        limits_client = oci.limits.QuotasClient(config)

        # Build quota statements from SKUs
        statements = []
        for sku_item in skus:
            sku = sku_item.get("sku", "")
            qty = sku_item.get("quantity", 0)
            statements.append(f"set compute quota vm-count to {qty} in tenancy")

        if statements:
            quota_response = limits_client.create_quota(
                oci.limits.models.CreateQuotaDetails(
                    compartment_id=tenancy_ocid,
                    name="oci-reseller-quotas",
                    description="Quotas set by OCI Reseller provisioning",
                    statements=statements,
                )
            )
            return {"quotas_applied": [quota_response.data.id]}

        return {"quotas_applied": []}

    except Exception as e:
        logger.error(f"apply_quotas failed for {tenancy_ocid}: {e}")
        raise


def test_connection() -> Dict[str, Any]:
    """Test OCI SDK connectivity."""
    if DRY_RUN:
        return {"status": "ok", "mode": "dry_run"}

    try:
        import oci
        config = _get_oci_config()
        identity = oci.identity.IdentityClient(config)
        tenancy = identity.get_tenancy(config["tenancy"]).data
        return {
            "status": "ok",
            "tenancy_name": tenancy.name,
            "tenancy_ocid": tenancy.id,
            "home_region": tenancy.home_region_key,
        }
    except Exception as e:
        return {"status": "error", "error": str(e)}
