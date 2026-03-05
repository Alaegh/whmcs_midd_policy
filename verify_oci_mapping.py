#!/usr/bin/env python3
"""
Vérification critique d'un mapping YAML OCI (SKU -> quota/IAM).

Contrôles couverts:
1) Validité structurelle YAML
2) Cohérence quotas OCI (service, quota_names, unit)
3) Détection des métriques non contrôlables par quota
4) Cohérence IAM (service + resource_types)
5) Cohérence métier (SKU vs ressource OCI)
6) Classification du service (quota/resource/consumption)
7) Résumé final + recommandations

Usage:
  python verify_oci_mapping.py \
      --input mapping_corrected.yaml \
      --profile DEFAULT \
      --compartment-id <ocid.tenancy> \
      --output verification_report.json

Notes:
- Le script se connecte à OCI via le SDK pour valider services/quotas.
- Si la connexion OCI échoue, il continue en mode offline partiel.
"""

from __future__ import annotations

import argparse
import json
import logging
import re
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

try:
    import yaml
except Exception as exc:  # pragma: no cover
    raise RuntimeError("PyYAML requis: pip install pyyaml") from exc


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("verify_oci_mapping")


EXPECTED_ROOT_KEYS = {"services"}
EXPECTED_ENTRY_KEYS = {"part_number", "display_name", "service_category", "metric_name", "oci_mapping"}
SPECIAL_QUOTA_MARKERS = {
    "REVIEW_REQUIRED",
    "NO_DEDICATED_QUOTA",
    "CLOUD_AT_CUSTOMER",
    "CLOUD_AT_CUSTOMER_NOT_APPLICABLE",
}

CONSUMPTION_PATTERNS = [
    r"\bqueries?\b",
    r"\brequests?\b",
    r"\btokens?\b",
    r"\bimages?\s+processed\b",
    r"\bgb\s+transferred\b",
    r"\bdata\s+transfer\b",
    r"\brecords?\b",
    r"\bapi\s+calls?\b",
    r"\bmessages?\b",
    r"\btransactions?\b",
]


def get_builtin_iam_resources() -> Dict[str, List[str]]:
    return {
        "compute": [
            "instance-family", "instance", "instance-image",
            "volume-attachment", "vnic-attachment", "console-history",
            "instance-configuration", "instance-pool", "cluster-network",
            "dedicated-vm-host", "capacity-reservation",
        ],
        "blockstorage": [
            "volume-family", "volumes", "volume-backups",
            "volume-group", "volume-group-backup", "boot-volume",
            "boot-volume-backup",
        ],
        "objectstorage": [
            "objectstorage-family", "object-family", "bucket",
            "object", "namespace", "preauthrequest",
        ],
        "file-storage": ["file-family", "file-system", "mount-target", "export-set"],
        "database": [
            "database-family", "db-system", "db-systems", "db-home", "db-homes", "database", "databases",
            "db-node", "db-nodes", "backup", "backups", "autonomous-database", "autonomous-databases",
            "autonomous-container-databases", "autonomous-backups", "exadata-infrastructure", "exadata-infrastructures",
            "vm-cluster", "vm-clusters", "cloud-exadata-infrastructure", "cloud-exadata-infrastructures",
            "cloud-vm-cluster", "cloud-vm-clusters",
        ],
        "database-family": [
            "database-family", "db-system", "db-systems", "db-home", "db-homes", "database", "databases",
            "db-node", "db-nodes", "backup", "backups", "autonomous-database", "autonomous-databases",
            "autonomous-container-databases", "autonomous-backups", "exadata-infrastructure", "exadata-infrastructures",
            "vm-cluster", "vm-clusters", "cloud-exadata-infrastructure", "cloud-exadata-infrastructures",
            "cloud-vm-cluster", "cloud-vm-clusters",
        ],
        "mysql": ["mysql-family", "mysql-db-system", "mysql-db-systems", "mysql-backup", "mysql-backups", "mysql-configurations", "mysql-channels"],
        "nosql": ["nosql-family", "nosql-tables", "nosql-rows"],
        "postgresql": ["postgresql-family", "postgresql-db-system", "postgresql-backup"],
        "virtual-network-family": [
            "virtual-network-family", "vcns", "subnets", "route-tables", "security-lists",
            "network-security-groups", "internet-gateways", "nat-gateways", "service-gateways",
            "local-peering-gateways", "remote-peering-connections", "drgs", "drg-attachments",
            "cpes", "ipsec-connections", "cross-connects", "cross-connect-groups", "virtual-circuits",
            "public-ips", "private-ips", "vlan",
        ],
        "load-balancer": ["load-balancers", "load-balancer-family"],
        "network-load-balancer": ["network-load-balancers", "network-load-balancer-family"],
        "dns": ["dns-family", "dns-zones", "dns-records"],
        "waf": ["waf-family", "waf-policy"],
        "waf-family": ["waf-family", "waf-policy"],
        "network-firewall": ["network-firewall-family", "network-firewall", "network-firewall-policy"],
        "network-firewall-family": ["network-firewall-family", "network-firewall", "network-firewall-policy"],
        "cluster-family": ["cluster-family", "clusters", "node-pools"],
        "streaming": ["streaming-family", "streams", "stream-pools", "connect-harnesses"],
        "functions": ["functions-family", "fn-app", "fn-function", "fn-invocation"],
        "functions-family": ["functions-family", "fn-app", "fn-function", "fn-invocation"],
        "api-gateway": ["api-gateway-family", "api-gateways", "api-deployments"],
        "kms": ["vaults", "keys", "key-delegate", "vault-family"],
        "identity": ["identity-family", "users", "groups", "policies", "compartments", "dynamic-groups", "tag-namespaces"],
        "analytics": ["analytics-family", "analytics-instances"],
        "integration": ["integration-family", "integration-instance"],
        "goldengate": ["goldengate-family", "goldengate-deployment", "goldengate-connection"],
        "redis": ["redis-family", "redis-clusters"],
        "opensearch": ["opensearch-family", "opensearch-clusters"],
        "data-science": ["data-science-family", "data-science-projects", "data-science-notebook-sessions", "data-science-models"],
        "log-analytics": ["log-analytics-family", "log-analytics-log-group"],
        "monitoring": ["monitoring-family", "metrics", "alarms"],
    }


def normalize_token(value: str) -> str:
    return re.sub(r"[^a-z0-9]", "", (value or "").lower())


def fetch_oci_quotas(config: Dict[str, Any], compartment_id: str) -> Tuple[Dict[str, List[Dict[str, Any]]], Set[str]]:
    import oci

    limits_client = oci.limits.LimitsClient(config)
    all_quotas: Dict[str, List[Dict[str, Any]]] = {}
    available_services: Set[str] = set()

    logger.info("Récupération des services OCI (limits)...")
    services = []
    page = None
    while True:
        kwargs = {"compartment_id": compartment_id}
        if page:
            kwargs["page"] = page
        resp = limits_client.list_services(**kwargs)
        services.extend(resp.data)
        page = resp.next_page
        if not page:
            break

    available_services = {s.name for s in services}

    for svc in services:
        svc_name = svc.name
        defs = []
        page = None
        while True:
            kwargs = {"compartment_id": compartment_id, "service_name": svc_name}
            if page:
                kwargs["page"] = page
            resp = limits_client.list_limit_definitions(**kwargs)
            defs.extend(resp.data)
            page = resp.next_page
            if not page:
                break

        if defs:
            all_quotas[svc_name] = [
                {
                    "name": d.name,
                    "description": getattr(d, "description", "") or "",
                }
                for d in defs
            ]

    logger.info("OCI: %s services, %s quotas", len(available_services), sum(len(v) for v in all_quotas.values()))
    return all_quotas, available_services


def load_yaml(path: Path) -> Dict[str, Any]:
    content = path.read_text(encoding="utf-8")
    data = yaml.safe_load(content)
    if not isinstance(data, dict):
        raise ValueError("Le YAML racine doit être un objet/dictionnaire.")
    return data


def is_consumption_metric(metric_name: str) -> bool:
    metric = (metric_name or "").lower()
    return any(re.search(pattern, metric) for pattern in CONSUMPTION_PATTERNS)


def classify_service(entry: Dict[str, Any]) -> str:
    quota = ((entry.get("oci_mapping") or {}).get("quota") or {})
    service_name = (quota.get("service_name") or "").lower()
    metric = (entry.get("metric_name") or "").lower()

    if is_consumption_metric(metric):
        return "consumption-based"

    quota_controlled_services = {
        "compute", "block-storage", "file-storage", "object-storage", "database", "mysql", "nosql", "postgresql"
    }
    resource_controlled_services = {
        "load-balancer", "network-load-balancer", "network-firewall", "api-gateway", "cluster", "cluster-family", "dns"
    }

    if service_name in quota_controlled_services:
        return "quota-controlled"
    if service_name in resource_controlled_services:
        return "resource-controlled"
    if any(k in metric for k in ["per month", "transfer", "request", "api calls", "queries", "tokens"]):
        return "consumption-based"
    return "resource-controlled"


def infer_expected_unit(metric_name: str, quota_names: List[str]) -> Optional[str]:
    metric = (metric_name or "").lower()
    qtext = " ".join(quota_names).lower()

    if "ecpu" in metric or "ecpu" in qtext:
        return "ecpu"
    if "ocpu" in metric or "core-count" in qtext:
        return "ocpu"
    if "gpu" in metric or "gpu-" in qtext:
        return "gpu"
    if any(k in metric for k in ["storage", "gigabyte", "gb", "nvme", "memory"]):
        return "gb"
    if any(k in metric for k in ["instance", "node", "cluster", "user"]):
        return "instance"
    return None


def check_business_coherence(entry: Dict[str, Any], quota_names: List[str]) -> List[Dict[str, str]]:
    issues: List[Dict[str, str]] = []
    display = (entry.get("display_name") or "").lower()
    category = (entry.get("service_category") or "").lower()
    joined = " ".join(quota_names).lower()

    is_compute = "compute" in display or "compute" in category
    is_gpu = "gpu" in display or "gpu" in category
    is_storage = "storage" in display or "storage" in category
    is_cloud_customer = "cloud@customer" in display or "cloud@customer" in category or "cloud at customer" in display

    if is_compute and "bigdata" in joined and "hpc" not in display:
        issues.append({
            "severity": "critical",
            "code": "BUSINESS_COMPUTE_TO_BIGDATA",
            "message": "SKU compute mappé vers quota bigdata (incohérent).",
        })

    if is_gpu and joined and "gpu" not in joined and not any(m in joined for m in ["review_required", "no_dedicated_quota"]):
        issues.append({
            "severity": "suspect",
            "code": "BUSINESS_GPU_NON_GPU_QUOTA",
            "message": "SKU GPU mappé vers quota non-GPU (suspect).",
        })

    if is_storage and any(k in joined for k in ["core-count", "ecpu", "ocpu"]) and "nvme" not in display:
        issues.append({
            "severity": "critical",
            "code": "BUSINESS_STORAGE_TO_COMPUTE",
            "message": "SKU storage mappé vers quota compute core (incohérent).",
        })

    if is_cloud_customer and joined and not any(k in joined for k in ["cloud_at_customer", "review_required", "no_dedicated_quota"]):
        issues.append({
            "severity": "suspect",
            "code": "BUSINESS_CLOUD_CUSTOMER_PUBLIC_QUOTA",
            "message": "SKU Cloud@Customer pointe vers quotas cloud public (à confirmer).",
        })

    return issues


def analyze_entry(
    entry: Dict[str, Any],
    quota_defs_by_service: Dict[str, List[Dict[str, Any]]],
    available_services: Set[str],
    iam_index: Dict[str, Set[str]],
) -> Tuple[str, List[Dict[str, str]], str]:
    issues: List[Dict[str, str]] = []

    missing = sorted(k for k in EXPECTED_ENTRY_KEYS if k not in entry)
    if missing:
        issues.append({
            "severity": "critical",
            "code": "STRUCT_MISSING_KEYS",
            "message": f"Clés manquantes: {', '.join(missing)}",
        })

    part_number = entry.get("part_number")
    if not isinstance(part_number, str) or not re.match(r"^[A-Z]\d{4,}$", part_number):
        issues.append({
            "severity": "suspect",
            "code": "STRUCT_PART_NUMBER_FORMAT",
            "message": "part_number format inhabituel.",
        })

    oci_mapping = entry.get("oci_mapping") or {}
    quota = oci_mapping.get("quota") or {}
    iam = oci_mapping.get("iam") or {}

    quota_service = str(quota.get("service_name") or "").strip()
    quota_names = quota.get("quota_names")
    unit = str(quota.get("unit") or "").strip().lower()

    if quota_names is None:
        quota_names = []
    if not isinstance(quota_names, list):
        issues.append({
            "severity": "critical",
            "code": "STRUCT_QUOTA_NAMES_TYPE",
            "message": "quota.quota_names doit être une liste.",
        })
        quota_names = []

    quota_names_norm = [str(q).strip() for q in quota_names if str(q).strip()]

    # Classification
    classification = classify_service(entry)

    # Critère 3: métriques non contrôlables
    metric_name = str(entry.get("metric_name") or "")
    if is_consumption_metric(metric_name) and quota_names_norm:
        if not all(q in SPECIAL_QUOTA_MARKERS for q in quota_names_norm):
            issues.append({
                "severity": "critical",
                "code": "METRIC_NON_CONTROLLABLE",
                "message": "Métrique de consommation/facturation mappée à des quotas; recommander quota_names: [].",
            })

    # Critère 2: cohérence quota service + quota names OCI
    known_service = quota_service in available_services if available_services else True
    if quota_service and not known_service and quota_names_norm and not all(q in SPECIAL_QUOTA_MARKERS for q in quota_names_norm):
        issues.append({
            "severity": "critical",
            "code": "QUOTA_SERVICE_UNKNOWN",
            "message": f"quota.service_name '{quota_service}' absent des services OCI régionaux.",
        })

    known_quotas = {d["name"] for d in quota_defs_by_service.get(quota_service, [])} if quota_service else set()
    for quota_name in quota_names_norm:
        if quota_name in SPECIAL_QUOTA_MARKERS:
            continue
        if known_quotas and quota_name not in known_quotas:
            issues.append({
                "severity": "critical",
                "code": "QUOTA_NAME_NOT_FOUND",
                "message": f"quota_name '{quota_name}' introuvable pour service '{quota_service}'.",
            })
        elif not known_quotas and quota_service and available_services:
            issues.append({
                "severity": "suspect",
                "code": "QUOTA_UNVERIFIED",
                "message": f"Quota '{quota_name}' non vérifiable (aucune limit definition chargée pour '{quota_service}').",
            })

    # Unit coherence
    expected_unit = infer_expected_unit(metric_name, quota_names_norm)
    if expected_unit and unit and expected_unit != unit and not (expected_unit == "instance" and unit in {"node", "cluster", "user", "instance"}):
        issues.append({
            "severity": "suspect",
            "code": "UNIT_MISMATCH",
            "message": f"Unit '{unit}' potentiellement incohérente (attendu: {expected_unit}).",
        })

    # Critère 4: IAM coherence
    iam_service = str(iam.get("service") or "").strip()
    resource_types = iam.get("resource_types") or []
    verbs = iam.get("verbs") or []

    if not iam:
        issues.append({
            "severity": "suspect",
            "code": "IAM_MISSING",
            "message": "Bloc IAM manquant.",
        })
    else:
        if not isinstance(resource_types, list):
            issues.append({
                "severity": "critical",
                "code": "IAM_RESOURCE_TYPES_TYPE",
                "message": "iam.resource_types doit être une liste.",
            })
            resource_types = []

        if not iam_service:
            issues.append({
                "severity": "suspect",
                "code": "IAM_SERVICE_MISSING",
                "message": "iam.service manquant.",
            })
        elif iam_service not in iam_index:
            issues.append({
                "severity": "suspect",
                "code": "IAM_SERVICE_UNKNOWN",
                "message": f"iam.service '{iam_service}' non reconnu dans le référentiel IAM.",
            })

        allowed = iam_index.get(iam_service, set())
        for rt in [str(x) for x in resource_types]:
            if allowed and normalize_token(rt) not in {normalize_token(a) for a in allowed}:
                issues.append({
                    "severity": "suspect",
                    "code": "IAM_RESOURCE_CROSS_SERVICE",
                    "message": f"resource_type '{rt}' ne semble pas appartenir à '{iam_service}'.",
                })

        if isinstance(verbs, list) and "manage" in [str(v).lower() for v in verbs] and len(verbs) >= 4:
            issues.append({
                "severity": "suspect",
                "code": "IAM_BROAD_PERMISSIONS",
                "message": "Policy IAM potentiellement trop large (inclut 'manage').",
            })

    # Critère 5: cohérence métier
    issues.extend(check_business_coherence(entry, quota_names_norm))

    # Statut entry
    severities = {i["severity"] for i in issues}
    if "critical" in severities:
        status = "CRITICAL"
    elif "suspect" in severities:
        status = "SUSPECT"
    else:
        status = "CORRECT"

    return status, issues, classification


def build_recommendations(codes_counter: Counter) -> List[str]:
    recs: List[str] = []
    if codes_counter["METRIC_NON_CONTROLLABLE"]:
        recs.append("Pour les métriques de consommation (requests/tokens/queries/API calls/data transfer), utiliser quota_names: [] et contrôle budgétaire/alerting.")
    if codes_counter["QUOTA_NAME_NOT_FOUND"] or codes_counter["QUOTA_SERVICE_UNKNOWN"]:
        recs.append("Régénérer la matrice services/limit_definitions OCI dans la région cible et corriger quota.service_name + quota_names.")
    if codes_counter["IAM_RESOURCE_CROSS_SERVICE"] or codes_counter["IAM_SERVICE_UNKNOWN"]:
        recs.append("Aligner iam.service avec le namespace OCI et limiter iam.resource_types aux types natifs du service.")
    if codes_counter["BUSINESS_COMPUTE_TO_BIGDATA"] or codes_counter["BUSINESS_STORAGE_TO_COMPUTE"]:
        recs.append("Corriger les mappings métier: compute->compute quotas, storage->storage quotas, éviter les croisements inter-services.")
    if codes_counter["UNIT_MISMATCH"]:
        recs.append("Normaliser unit selon le quota ciblé: ocpu/ecpu, gb, instance/node/cluster.")
    if not recs:
        recs.append("Aucune anomalie majeure détectée; maintenir une validation OCI périodique par région.")
    return recs


def compute_reliability_score(critical_count: int, suspect_count: int, total: int) -> int:
    if total <= 0:
        return 0
    penalty = (critical_count * 3 + suspect_count) / max(total, 1)
    score = max(0, min(100, int(round(100 - penalty * 10))))
    return score


def verify_file(
    input_path: Path,
    profile: str,
    config_file: str,
    compartment_id: Optional[str],
    region_override: Optional[str],
) -> Dict[str, Any]:
    data = load_yaml(input_path)

    unknown_root = sorted(set(data.keys()) - (EXPECTED_ROOT_KEYS | {"_comment", "generated_at", "total_skus"}))
    root_issues: List[Dict[str, str]] = []
    if "services" not in data or not isinstance(data.get("services"), list):
        raise ValueError("Le YAML doit contenir 'services' (liste).")
    if unknown_root:
        root_issues.append({
            "severity": "suspect",
            "code": "STRUCT_UNKNOWN_ROOT_KEYS",
            "message": f"Clés racine inattendues: {', '.join(unknown_root)}",
        })

    services: List[Dict[str, Any]] = data["services"]

    # OCI fetch
    all_quotas: Dict[str, List[Dict[str, Any]]] = {}
    available_services: Set[str] = set()
    oci_connected = False
    oci_error: Optional[str] = None

    try:
        import oci

        cfg = oci.config.from_file(config_file, profile)
        if region_override:
            cfg["region"] = region_override

        effective_compartment = compartment_id or cfg.get("tenancy")
        if not effective_compartment:
            raise RuntimeError("compartment-id non fourni et tenancy absent du config OCI.")

        all_quotas, available_services = fetch_oci_quotas(cfg, effective_compartment)
        oci_connected = True
    except Exception as exc:  # pragma: no cover - dépend du runtime OCI
        oci_error = str(exc)
        logger.warning("Mode offline: validation OCI partielle (%s)", oci_error)

    iam_raw = get_builtin_iam_resources()
    iam_index: Dict[str, Set[str]] = {k: set(v) for k, v in iam_raw.items()}

    entries_report: List[Dict[str, Any]] = []
    critical_errors: List[Dict[str, Any]] = []
    suspect_mappings: List[Dict[str, Any]] = []
    correct_mappings: List[Dict[str, Any]] = []
    issue_codes = Counter()
    status_counter = Counter()
    class_counter = Counter()

    if root_issues:
        for issue in root_issues:
            issue_codes[issue["code"]] += 1

    for entry in services:
        status, issues, classification = analyze_entry(entry, all_quotas, available_services, iam_index)
        status_counter[status] += 1
        class_counter[classification] += 1

        for issue in issues:
            issue_codes[issue["code"]] += 1

        row = {
            "part_number": entry.get("part_number"),
            "display_name": entry.get("display_name"),
            "classification": classification,
            "status": status,
            "issues": issues,
        }
        entries_report.append(row)

        if status == "CRITICAL":
            critical_errors.append(row)
        elif status == "SUSPECT":
            suspect_mappings.append(row)
        else:
            correct_mappings.append(row)

    recommendations = build_recommendations(issue_codes)
    reliability_score = compute_reliability_score(status_counter["CRITICAL"], status_counter["SUSPECT"], len(services))

    return {
        "meta": {
            "input_file": str(input_path),
            "checked_at": datetime.now(timezone.utc).isoformat(),
            "oci_connected": oci_connected,
            "oci_error": oci_error,
            "total_entries": len(services),
        },
        "summary": {
            "critical_count": status_counter["CRITICAL"],
            "suspect_count": status_counter["SUSPECT"],
            "correct_count": status_counter["CORRECT"],
            "classification_breakdown": dict(class_counter),
            "issue_code_counts": dict(issue_codes),
            "reliability_score": reliability_score,
        },
        "root_issues": root_issues,
        "critical_errors": critical_errors,
        "suspect_mappings": suspect_mappings,
        "correct_mappings": correct_mappings,
        "recommendations": recommendations,
        "entries": entries_report,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Vérification critique d'un mapping OCI YAML")
    parser.add_argument("--input", required=True, help="Chemin du YAML à vérifier")
    parser.add_argument("--output", default="verification_report.json", help="Chemin du rapport JSON")
    parser.add_argument("--profile", default="DEFAULT", help="Profil OCI")
    parser.add_argument("--config-file", default=str(Path.home() / ".oci" / "config"), help="Fichier config OCI")
    parser.add_argument("--compartment-id", default=None, help="OCID du compartment/tenancy pour OCI Limits")
    parser.add_argument("--region", default=None, help="Override région OCI")

    args = parser.parse_args()

    report = verify_file(
        input_path=Path(args.input),
        profile=args.profile,
        config_file=args.config_file,
        compartment_id=args.compartment_id,
        region_override=args.region,
    )

    output_path = Path(args.output)
    output_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")

    s = report["summary"]
    print("=" * 72)
    print("VÉRIFICATION OCI MAPPING")
    print("=" * 72)
    print(f"Entrées:        {report['meta']['total_entries']}")
    print(f"Critiques:      {s['critical_count']}")
    print(f"Suspectes:      {s['suspect_count']}")
    print(f"Correctes:      {s['correct_count']}")
    print(f"Score fiabilité:{s['reliability_score']}/100")
    print(f"OCI connecté:   {report['meta']['oci_connected']}")
    if report["meta"]["oci_error"]:
        print(f"OCI erreur:     {report['meta']['oci_error']}")
    print(f"Rapport JSON:   {output_path}")
    print("=" * 72)


if __name__ == "__main__":
    main()
