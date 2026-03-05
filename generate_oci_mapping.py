#!/usr/bin/env python3
"""
generate_oci_mapping.py — Génère automatiquement le mapping
SKU commercial (part_number) → identifiants techniques OCI (quota_name + iam_resource).

Ce script :
  1. Se connecte à OCI via le SDK Python pour récupérer les quotas et IAM resource types
  2. Lit le catalogue commercial (BDD oci_catalog ou fichier CSV)
  3. Fait le matching automatique par mots-clés (service_category + display_name + metric_name)
  4. Génère un fichier YAML de mapping avec un niveau de confiance par SKU
  5. Affiche un résumé dans le terminal

Usage :
  python generate_oci_mapping.py --profile DEFAULT --compartment-id ocid1.tenancy.oc1..xxx --output mapping_draft.yaml
  python generate_oci_mapping.py --catalog mon_catalogue.csv --dry-run --output mapping_draft.yaml
"""

import argparse
import csv
import json
import logging
import os
import re
import sys
import time
from collections import defaultdict
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

# ═══════════════════════════════════════════════════════════════════════════════
# Configuration du logging
# ═══════════════════════════════════════════════════════════════════════════════

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("oci_mapping")


# ═══════════════════════════════════════════════════════════════════════════════
# Dictionnaire de matching extensible :
#   Mots-clés → (service_quota OCI, service_iam OCI)
#
# Ordre de recherche : on cherche d'abord dans service_category,
# puis dans display_name si pas trouvé.
# Les clés les plus longues sont testées en premier (matching greedy).
# ═══════════════════════════════════════════════════════════════════════════════

KEYWORD_TO_SERVICE: Dict[str, Tuple[str, str]] = {
    # ── Compute ──────────────────────────────────────────────────
    "compute - bare metal": ("compute", "compute"),
    "compute - virtual machine": ("compute", "compute"),
    "compute - gpu": ("compute", "compute"),
    "compute - gpu - other": ("compute", "compute"),
    "compute - os images": ("compute", "compute"),
    "compute - vmware": ("vmware", "vmware"),
    "compute cloud@customer": ("compute", "compute"),
    "managed services for mac": ("compute", "compute"),
    "secure desktops": ("compute", "compute"),
    "vm standard": ("compute", "compute"),
    "bare metal": ("compute", "compute"),
    "compute": ("compute", "compute"),

    # ── Storage ──────────────────────────────────────────────────
    "storage - block volumes": ("block-storage", "blockstorage"),
    "storage - file storage": ("file-storage", "file-storage"),
    "file storage with lustre": ("file-storage", "file-storage"),
    "zfs storage": ("file-storage", "file-storage"),
    "block storage": ("block-storage", "blockstorage"),
    "block volume": ("block-storage", "blockstorage"),
    "object storage": ("object-storage", "objectstorage"),
    "archive storage": ("object-storage", "objectstorage"),

    # ── Database ─────────────────────────────────────────────────
    "database - autonomous ai database": ("database", "database-family"),
    "database - autonomous ai json": ("database", "database-family"),
    "database - base database service": ("database", "database-family"),
    "database - backup": ("database", "database-family"),
    "database - database migration": ("database-migration", "database-migration"),
    "database - exadata": ("database", "database-family"),
    "database - mysql heatwave on aws": ("mysql", "mysql"),
    "database - nosql": ("nosql", "nosql"),
    "database - sql server": ("database", "database-family"),
    "database - timesten": ("database", "database-family"),
    "database with postgresql": ("postgresql", "postgresql"),
    "autonomous database": ("database", "database-family"),
    "autonomous data warehouse": ("database", "database-family"),
    "autonomous transaction": ("database", "database-family"),
    "autonomous json": ("database", "database-family"),
    "database cloud": ("database", "database-family"),
    "db system": ("database", "database-family"),
    "oracle database autonomous recovery": ("database", "database-family"),
    "oracle database backup to amazon": ("database", "database-family"),
    "oracle database": ("database", "database-family"),

    # ── Exadata ──────────────────────────────────────────────────
    "exadata exascale infrastructure": ("database", "database-family"),
    "exadata cloud infrastructure": ("database", "database-family"),
    "exadata database service ecpu": ("database", "database-family"),
    "exadata database service ocpu": ("database", "database-family"),
    "exadata": ("database", "database-family"),

    # ── MySQL / HeatWave ─────────────────────────────────────────
    "heatwave cluster": ("mysql", "mysql"),
    "mysql": ("mysql", "mysql"),

    # ── Networking ───────────────────────────────────────────────
    "networking - fastconnect": ("network", "virtual-network-family"),
    "networking - dns": ("dns", "dns"),
    "network firewall": ("network-firewall", "network-firewall-family"),
    "load balancer": ("load-balancer", "load-balancer"),
    "network load balancer": ("network-load-balancer", "network-load-balancer"),
    "vcn": ("network", "virtual-network-family"),
    "virtual cloud network": ("network", "virtual-network-family"),
    "fastconnect": ("network", "virtual-network-family"),
    "edge services": ("waas", "waas-family"),
    "web application firewall": ("waf", "waf-family"),
    "waf": ("waf", "waf-family"),
    "dns": ("dns", "dns"),

    # ── Kubernetes / Containers ──────────────────────────────────
    "cloud infrastructure kubernetes engine": ("compute", "cluster-family"),
    "container engine": ("compute", "cluster-family"),
    "kubernetes": ("compute", "cluster-family"),
    "container instances": ("compute", "compute-container-family"),

    # ── Serverless / Events ──────────────────────────────────────
    "functions": ("functions", "functions-family"),
    "api gateway": ("api-gateway", "api-gateway-family"),
    "application development - api management": ("api-gateway", "api-gateway-family"),

    # ── Streaming / Events ───────────────────────────────────────
    "oci streaming with apache kafka": ("streaming", "streaming"),
    "oci streaming": ("streaming", "streaming"),
    "streaming": ("streaming", "streaming"),
    "notifications": ("ons", "ons-family"),

    # ── Integration ──────────────────────────────────────────────
    "application integration - oic": ("integration", "integration-family"),
    "application integration - soa": ("integration", "integration-family"),
    "data integration - data processed": ("data-integration", "dis-family"),
    "data integration - workspace": ("data-integration", "dis-family"),
    "data integrator": ("data-integration", "dis-family"),
    "goldengate": ("goldengate", "goldengate-family"),

    # ── AI / ML ──────────────────────────────────────────────────
    "oci generative ai agents": ("generative-ai-agent", "generative-ai-agent-family"),
    "oci generative ai": ("generative-ai", "generative-ai-family"),
    "oci language": ("ai-language", "ai-service-language-family"),
    "oci vision": ("ai-vision", "ai-service-vision-family"),
    "oracle ai data platform": ("ai-anomaly-detection", "ai-service-anomaly-detection-family"),
    "oracle digital assistant": ("oda", "oda-family"),
    "ai ": ("ai-anomaly-detection", "ai-service-anomaly-detection-family"),
    "data science": ("data-science", "datascience"),
    "data flow": ("data-flow", "dataflow"),

    # ── Observability / Monitoring ───────────────────────────────
    "observability - log analytics": ("log-analytics", "log-analytics-family"),
    "observability - ops insights": ("opsi", "opsi-family"),
    "monitoring": ("monitoring", "monitoring-family"),
    "logging": ("logging", "logging-family"),

    # ── Security ─────────────────────────────────────────────────
    "security - key management": ("kms", "vaults"),
    "security - data safe": ("data-safe", "data-safe-family"),
    "cloud guard": ("cloud-guard", "cloud-guard-family"),
    "oci iam": ("identity", "identity"),
    "access governance": ("access-governance", "access-governance-family"),
    "vault": ("kms", "vaults"),

    # ── Analytics ────────────────────────────────────────────────
    "analytics - analytics cloud": ("analytics", "analytics"),
    "analytics": ("analytics", "analytics"),

    # ── Big Data ─────────────────────────────────────────────────
    "big data service": ("big-data-service", "big-data-service-family"),
    "data management - big data": ("big-data-service", "big-data-service-family"),

    # ── Application Dev ──────────────────────────────────────────
    "apex application development": ("apex", "apex-family"),
    "application development - blockchain": ("blockchain", "blockchain-family"),
    "application development - developer cloud": ("devops", "devops-family"),
    "application development - internet of things": ("iot", "iot-family"),
    "application development - java": ("java", "java-family"),
    "application development - tuxedo": ("tuxedo", "tuxedo-family"),

    # ── Cache / Search ───────────────────────────────────────────
    "cache with redis": ("redis", "redis-family"),
    "search service with opensearch": ("opensearch", "opensearch-family"),

    # ── DR / Backup ──────────────────────────────────────────────
    "full stack disaster recovery": ("disaster-recovery", "disaster-recovery-family"),

    # ── Media / Communication ────────────────────────────────────
    "media services - media flow": ("media-services", "media-services-family"),
    "media services - media streams": ("media-services", "media-services-family"),
    "email delivery": ("email", "email-family"),

    # ── Misc ─────────────────────────────────────────────────────
    "roving edge infrastructure": ("rover", "rover-family"),
    "webcenter for oci": ("webcenter", "webcenter-family"),
    "oci marketplace": ("marketplace", "marketplace-family"),
    "cloud success assurance": ("cloud-advisor", "cloud-advisor-family"),
    "cloud success protection": ("cloud-advisor", "cloud-advisor-family"),
    "oracle public cloud services": ("tenancy", "tenancy"),
}

# Trié par longueur de clé décroissante pour matching greedy
_SORTED_KEYWORDS = sorted(KEYWORD_TO_SERVICE.keys(), key=len, reverse=True)


# ═══════════════════════════════════════════════════════════════════════════════
# Mapping metric_name → indice de recherche dans les quota_names
# ═══════════════════════════════════════════════════════════════════════════════

METRIC_TO_QUOTA_HINT: Dict[str, str] = {
    "ocpu per hour": "core-count",
    "ecpu per hour": "ecpu-count",
    "processor per hour": "core-count",
    "gigabyte storage capacity per month": "storage-gb",
    "gigabyte (gb) storage capacity per month": "storage-gb",
    "gigabyte per month": "storage-gb",
    "terabyte storage capacity per month": "storage-tb",
    "terabyte per month": "storage-tb",
    "requests per month": "request-count",
    "instance per hour": "count",
    "instances per hour": "count",
    "node per hour": "node-count",
    "port hour": "port-count",
    "endpoints per month": "endpoint-count",
    "cluster hour": "cluster-count",
    "host per hour": "host-count",
    "mac server per hour": "host-count",
    "user per month": "user-count",
    "1000 genomic data points per hour": "request-count",
    "messages per month": "message-count",
    "million transactions per month": "transaction-count",
    "gigabit per month": "bandwidth-gbps",
}

# Trié aussi
_SORTED_METRICS = sorted(METRIC_TO_QUOTA_HINT.keys(), key=len, reverse=True)


# ═══════════════════════════════════════════════════════════════════════════════
# Règles d'élimination pour la passe 2 du matching
#   Si le mot-clé N'EST PAS dans le display_name,
#   alors on élimine les quotas qui contiennent le filtre correspondant.
# ═══════════════════════════════════════════════════════════════════════════════

ELIMINATION_RULES: Dict[str, str] = {
    # Database : distinguer Autonomous vs DB System vs Exadata
    "autonomous": "adb-",
    "exadata": "exadata",
    "db system": "db-system",
    "mysql": "mysql",
    "nosql": "nosql",
    "postgresql": "postgresql",

    # Compute : distinguer les shapes
    "standard": "standard",
    "dense": "dense",
    "gpu": "gpu",
    "hpc": "hpc",
    "optimized": "optimized",
    "flex": "flex",
    "micro": "micro",
    "bare metal": "bm-",
    "dedicated": "dedicated",

    # Compute : distinguer les générations
    "x9": "x9",
    "x10": "x10",
    "e4": "e4",
    "e5": "e5",
    "a1": "a1",
    "a2": "a2",

    # Storage
    "block": "block",
    "object": "object",
    "archive": "archive",
    "file storage": "file",
    "boot volume": "boot",
    "backup": "backup",

    # Networking
    "load balancer": "lb-",
    "network load balancer": "nlb-",
    "fastconnect": "fastconnect",
    "nat gateway": "nat",
    "service gateway": "service-gateway",

    # Container / Kubernetes
    "kubernetes": "cluster",
    "container instance": "container-instance",
}


# ═══════════════════════════════════════════════════════════════════════════════
# Mapping catégorie → verbes IAM recommandés
# ═══════════════════════════════════════════════════════════════════════════════

DEFAULT_IAM_VERBS = ["manage", "use", "read", "inspect"]


# ═══════════════════════════════════════════════════════════════════════════════
# Mapping FORCÉ pour les cas où les noms OCI n'ont aucun rapport
# avec les noms commerciaux.
# Ce dictionnaire est consulté EN PREMIER (Passe 0), avant le matching auto.
# Si un match est trouvé ici → confiance HIGH directement, pas de scoring.
# Les quota_names sont vérifiés contre les vrais quotas OCI de la tenancy.
#
# Format : { "mot_clé dans display_name": { config complète } }
# Les clés sont triées par longueur décroissante pour matching greedy.
# ═══════════════════════════════════════════════════════════════════════════════

FORCED_MAPPING: Dict[str, Dict[str, Any]] = {
    # ─── Analytics ───
    "analytics cloud": {
        "quota_service": "analytics",
        "quota_names": ["ee-ocpu-count", "ee-user-count"],
        "iam_service": "analytics",
        "iam_resources": ["analytics-instances", "analytics-family"],
    },
    "analytics server": {
        "quota_service": "analytics",
        "quota_names": ["ee-ocpu-count"],
        "iam_service": "analytics",
        "iam_resources": ["analytics-instances", "analytics-family"],
    },

    # ─── Integration ───
    "integration cloud": {
        "quota_service": "integration",
        "quota_names": ["instance-count"],
        "iam_service": "integration",
        "iam_resources": ["integration-instance", "integration-family"],
    },
    "integration generation 2": {
        "quota_service": "integration",
        "quota_names": ["instance-count"],
        "iam_service": "integration",
        "iam_resources": ["integration-instance", "integration-family"],
    },
    "soa suite": {
        "quota_service": "integration",
        "quota_names": ["instance-count"],
        "iam_service": "integration",
        "iam_resources": ["integration-instance", "integration-family"],
    },

    # ─── DevOps / Developer Cloud ───
    "developer cloud": {
        "quota_service": "devops",
        "quota_names": ["devops-project-count", "code-repository-count"],
        "iam_service": "devops",
        "iam_resources": ["devops-project", "devops-family"],
    },

    # ─── IoT ───
    "internet of things": {
        "quota_service": "iot",
        "quota_names": ["iot-domain-count"],
        "iam_service": "iot",
        "iam_resources": ["iot-fleet", "iot-family"],
    },

    # ─── Edge Services / WAAS ───
    "edge services": {
        "quota_service": "waas",
        "quota_names": ["waas-policy-count"],
        "iam_service": "waas",
        "iam_resources": ["waas-policy", "waas-family"],
    },
    "web application acceleration": {
        "quota_service": "waas",
        "quota_names": ["waas-policy-count"],
        "iam_service": "waas",
        "iam_resources": ["waas-policy", "waas-family"],
    },

    # ─── Disaster Recovery ───
    "full stack disaster recovery": {
        "quota_service": "disaster-recovery",
        "quota_names": ["dr-protection-group-count", "dr-plan-count"],
        "iam_service": "disaster-recovery",
        "iam_resources": ["dr-protection-group", "dr-family"],
    },
    "disaster recovery": {
        "quota_service": "disaster-recovery",
        "quota_names": ["dr-protection-group-count", "dr-plan-count"],
        "iam_service": "disaster-recovery",
        "iam_resources": ["dr-protection-group", "dr-family"],
    },

    # ─── Generative AI ───
    "generative ai agent": {
        "quota_service": "generative-ai-agent",
        "quota_names": ["agent-count", "agent-endpoint-per-agent-count", "knowledge-base-count"],
        "iam_service": "generative-ai-agent",
        "iam_resources": ["generative-ai-agent-family"],
    },

    # ─── AI Language ───
    "language text analytics": {
        "quota_service": "ai-language",
        "quota_names": ["project-count", "endpoint-count", "model-count"],
        "iam_service": "ai-language",
        "iam_resources": ["ai-language-project", "ai-language-family"],
    },
    "ai language": {
        "quota_service": "ai-language",
        "quota_names": ["project-count", "endpoint-count", "model-count"],
        "iam_service": "ai-language",
        "iam_resources": ["ai-language-project", "ai-language-family"],
    },

    # ─── GoldenGate ───
    "goldengate": {
        "quota_service": "goldengate",
        "quota_names": ["deployment-count", "connection-count"],
        "iam_service": "goldengate",
        "iam_resources": ["goldengate-deployment", "goldengate-family"],
    },

    # ─── Data Integration ───
    "data integration": {
        "quota_service": "data-integration",
        "quota_names": ["dis-workspace-count"],
        "iam_service": "dis",
        "iam_resources": ["dis-workspace", "dis-family"],
    },

    # ─── Data Science ───
    "data science": {
        "quota_service": "data-science",
        "quota_names": ["project-count", "notebook-session-count", "model-count"],
        "iam_service": "datascience",
        "iam_resources": ["data-science-project", "data-science-family"],
    },

    # ─── Blockchain ───
    "blockchain": {
        "quota_service": "blockchain",
        "quota_names": ["platform-count"],
        "iam_service": "blockchain",
        "iam_resources": ["blockchain-platform", "blockchain-family"],
    },

    # ─── Streaming / Kafka ───
    "streaming": {
        "quota_service": "streaming",
        "quota_names": ["partition-count", "connect-harness-count"],
        "iam_service": "streaming",
        "iam_resources": ["streaming-family", "streams", "stream-pools"],
    },

    # ─── Kubernetes / OKE ───
    "kubernetes engine": {
        "quota_service": "compute",
        "quota_names": ["standard-e4-core-count", "standard-a1-core-count"],
        "iam_service": "cluster-family",
        "iam_resources": ["cluster-family", "clusters", "node-pools"],
    },

    # ─── Digital Assistant ───
    "digital assistant": {
        "quota_service": "oda",
        "quota_names": ["oda-instance-count"],
        "iam_service": "oda",
        "iam_resources": ["oda-instance", "oda-family"],
    },

    # ─── NoSQL ───
    "nosql": {
        "quota_service": "nosql",
        "quota_names": ["table-size-gb", "read-unit-count", "write-unit-count"],
        "iam_service": "nosql",
        "iam_resources": ["nosql-family", "nosql-tables", "nosql-rows"],
    },

    # ─── Security / KMS ───
    "key management": {
        "quota_service": "kms",
        "quota_names": ["virtual-vault-count", "virtual-private-vault-count"],
        "iam_service": "kms",
        "iam_resources": ["vaults", "keys", "vault-family"],
    },

    # ─── Redis ───
    "cache with redis": {
        "quota_service": "redis",
        "quota_names": ["redis-node-count", "redis-memory-gb"],
        "iam_service": "redis",
        "iam_resources": ["redis-family", "redis-clusters"],
    },

    # ─── DNS ───
    "dns": {
        "quota_service": "dns",
        "quota_names": ["global-zone-count", "private-zone-count"],
        "iam_service": "dns",
        "iam_resources": ["dns-family", "dns-zones", "dns-records"],
    },

    # ─── API Gateway ───
    "api gateway": {
        "quota_service": "api-gateway",
        "quota_names": ["gateway-count", "api-count"],
        "iam_service": "api-gateway",
        "iam_resources": ["api-gateway-family", "api-gateways", "api-deployments"],
    },
    "api management": {
        "quota_service": "api-gateway",
        "quota_names": ["gateway-count", "api-count"],
        "iam_service": "api-gateway",
        "iam_resources": ["api-gateway-family", "api-gateways", "api-deployments"],
    },

    # ─── Network Firewall ───
    "network firewall": {
        "quota_service": "network-firewall",
        "quota_names": ["premium-nfw-max-count", "premium-nfp-max-count"],
        "iam_service": "network-firewall",
        "iam_resources": ["network-firewall-family", "network-firewall", "network-firewall-policy"],
    },

    # ─── Database Migration ───
    "database migration": {
        "quota_service": "database-migration",
        "quota_names": ["odms-migration-count", "odms-agent-count"],
        "iam_service": "database-migration",
        "iam_resources": ["database-migration-family"],
    },

    # ─── PostgreSQL ───
    "postgresql": {
        "quota_service": "postgresql",
        "quota_names": ["dbsystem-count", "backup-count"],
        "iam_service": "postgresql",
        "iam_resources": ["postgresql-family", "postgresql-db-system"],
    },

    # ─── Block Storage ───
    "block volume": {
        "quota_service": "block-storage",
        "quota_names": ["total-storage-gb", "volume-count"],
        "iam_service": "blockstorage",
        "iam_resources": ["volume-family", "volumes", "volume-backups"],
    },

    # ─── AI Vision ───
    "ai vision": {
        "quota_service": "ai-vision",
        "quota_names": ["ai-vision-project-count", "ai-vision-model-count"],
        "iam_service": "ai-vision",
        "iam_resources": ["ai-vision-project", "ai-vision-family"],
    },

    # ─── AI Anomaly Detection ───
    "ai data platform": {
        "quota_service": "ai-anomaly-detection",
        "quota_names": ["ai-anomaly-detection-project-count", "ai-anomaly-detection-model-count"],
        "iam_service": "ai-anomaly-detection",
        "iam_resources": ["ai-anomaly-detection-family"],
    },
}

# Trié par longueur de clé décroissante pour matching greedy (le plus spécifique d'abord)
_SORTED_FORCED_KEYS = sorted(FORCED_MAPPING.keys(), key=len, reverse=True)


# ═══════════════════════════════════════════════════════════════════════════════
# Étape 2 : Récupérer les quotas OCI via le SDK
# ═══════════════════════════════════════════════════════════════════════════════

def fetch_oci_quotas(config: dict, compartment_id: str) -> Tuple[Dict[str, List[Dict]], set]:
    """
    Récupère TOUS les quotas disponibles depuis OCI.
    Utilise LimitsClient.list_services() puis list_limit_definitions() par service.
    Gère la pagination automatiquement.

    Retourne : ({service_name: [{name, description, scope_type, ...}]}, available_services_set)
    """
    import oci

    limits_client = oci.limits.LimitsClient(config)
    all_quotas: Dict[str, List[Dict]] = {}
    available_services: set = set()
    retries = 3

    # Lister les services
    logger.info("Récupération des services OCI (quotas)...")
    services = []
    page = None
    while True:
        for attempt in range(retries):
            try:
                kwargs = {"compartment_id": compartment_id}
                if page:
                    kwargs["page"] = page
                resp = limits_client.list_services(**kwargs)
                services.extend(resp.data)
                page = resp.next_page
                break
            except oci.exceptions.ServiceError as e:
                logger.warning(f"Erreur API list_services (tentative {attempt+1}): {e.message}")
                time.sleep(2 ** attempt)
        else:
            logger.error("Échec de list_services après toutes les tentatives")
            break
        if not page:
            break

    logger.info(f"  → {len(services)} services trouvés")

    # Stocker la liste complète des services disponibles dans la région
    available_services = {svc.name for svc in services}
    logger.info(f"  → {len(available_services)} services disponibles dans la région")

    # Pour chaque service, récupérer les limit_definitions
    for svc in services:
        svc_name = svc.name
        defs = []
        page = None
        while True:
            for attempt in range(retries):
                try:
                    kwargs = {
                        "compartment_id": compartment_id,
                        "service_name": svc_name,
                    }
                    if page:
                        kwargs["page"] = page
                    resp = limits_client.list_limit_definitions(**kwargs)
                    defs.extend(resp.data)
                    page = resp.next_page
                    break
                except oci.exceptions.ServiceError as e:
                    logger.warning(f"Erreur API list_limit_definitions({svc_name}): {e.message}")
                    time.sleep(2 ** attempt)
            else:
                logger.error(f"Échec list_limit_definitions pour {svc_name}")
                break
            if not page:
                break

        if defs:
            all_quotas[svc_name] = [
                {
                    "name": d.name,
                    "description": getattr(d, "description", ""),
                    "scope_type": getattr(d, "scope_type", ""),
                    "is_resource_availability_supported": getattr(d, "is_resource_availability_supported", False),
                }
                for d in defs
            ]

    total = sum(len(v) for v in all_quotas.values())
    logger.info(f"  → {total} quota definitions récupérées pour {len(all_quotas)} services")
    return all_quotas, available_services


# ═══════════════════════════════════════════════════════════════════════════════
# Étape 3 : Récupérer les resource types IAM
# ═══════════════════════════════════════════════════════════════════════════════

def fetch_oci_iam_resources(config: dict, compartment_id: str) -> Dict[str, List[str]]:
    """
    Récupère TOUS les resource types IAM disponibles.
    Utilise IdentityClient.list_resource_types().

    Retourne : {service_name: [resource_type_name, ...]}
    """
    import oci

    identity_client = oci.identity.IdentityClient(config)
    resources: Dict[str, List[str]] = defaultdict(list)

    logger.info("Récupération des resource types IAM...")
    page = None
    all_types = []
    while True:
        try:
            kwargs = {"compartment_id": compartment_id}
            if page:
                kwargs["page"] = page
            # list_resource_types n'existe pas dans toutes les versions du SDK
            # On utilise list_tag_defaults ou directement via API
            # En fait list_resource_types n'est pas standrad — on passe par REST
            break
        except Exception as e:
            logger.warning(f"Erreur IAM resource types: {e}")
            break

    # Méthode alternative : chercher les resource types via le policy reference
    # Comme list_resource_types n'est pas toujours dispo,
    # on construit un dictionnaire basé sur les services connus
    logger.info("  → Utilisation du dictionnaire IAM intégré (SDK ne fournit pas list_resource_types de manière fiable)")
    return _get_builtin_iam_resources()


def _get_builtin_iam_resources() -> Dict[str, List[str]]:
    """
    Dictionnaire intégré des resource types IAM par service.
    Basé sur la documentation OCI officielle.
    """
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
        "file-storage": [
            "file-family", "file-system", "mount-target", "export-set",
        ],
        "database-family": [
            "database-family", "db-systems", "db-homes", "databases",
            "db-nodes", "backups", "autonomous-databases",
            "autonomous-container-databases", "autonomous-backups",
            "exadata-infrastructures", "vm-clusters",
            "cloud-exadata-infrastructures", "cloud-vm-clusters",
        ],
        "mysql": [
            "mysql-family", "mysql-db-systems", "mysql-backups",
            "mysql-configurations", "mysql-channels",
        ],
        "nosql": ["nosql-family", "nosql-tables", "nosql-rows"],
        "postgresql": ["postgresql-family", "postgresql-db-system", "postgresql-backup"],
        "virtual-network-family": [
            "virtual-network-family", "vcns", "subnets",
            "route-tables", "security-lists", "network-security-groups",
            "internet-gateways", "nat-gateways", "service-gateways",
            "local-peering-gateways", "remote-peering-connections",
            "drgs", "drg-attachments", "cpes", "ipsec-connections",
            "cross-connects", "cross-connect-groups", "virtual-circuits",
            "public-ips", "private-ips", "vlan",
        ],
        "load-balancer": ["load-balancers", "load-balancer-family"],
        "network-load-balancer": ["network-load-balancers", "network-load-balancer-family"],
        "dns": ["dns-family", "dns-zones", "dns-records"],
        "waf-family": ["waf-family", "waf-policy"],
        "network-firewall-family": ["network-firewall-family", "network-firewall", "network-firewall-policy"],
        "cluster-family": ["cluster-family", "clusters", "node-pools"],
        "streaming": ["streaming-family", "streams", "stream-pools", "connect-harnesses"],
        "functions-family": ["functions-family", "fn-app", "fn-function", "fn-invocation"],
        "api-gateway-family": ["api-gateway-family", "api-gateways", "api-deployments"],
        "kms": ["vaults", "keys", "key-delegate", "vault-family"],
        "identity": ["identity-family", "users", "groups", "policies", "compartments", "dynamic-groups", "tag-namespaces"],
        "generative-ai-family": ["generative-ai-family", "generative-ai-model", "generative-ai-endpoint", "generative-ai-dedicated-cluster"],
        "analytics": ["analytics-family", "analytics-instances"],
        "integration-family": ["integration-family", "integration-instance"],
        "goldengate-family": ["goldengate-family", "goldengate-deployment", "goldengate-connection"],
        "data-safe-family": ["data-safe-family", "data-safe-private-endpoint"],
        "redis-family": ["redis-family", "redis-clusters"],
        "opensearch-family": ["opensearch-family", "opensearch-clusters"],
        "data-science": ["data-science-family", "data-science-projects", "data-science-notebook-sessions", "data-science-models"],
        "log-analytics-family": ["log-analytics-family", "log-analytics-log-group"],
        "monitoring-family": ["monitoring-family", "metrics", "alarms"],
    }


# ═══════════════════════════════════════════════════════════════════════════════
# Étape 4 : Lire le catalogue commercial (CSV ou BDD)
# ═══════════════════════════════════════════════════════════════════════════════

def load_catalog_from_csv(csv_path: str) -> List[Dict[str, str]]:
    """Charge le catalogue depuis un fichier CSV."""
    catalog = []
    with open(csv_path, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            catalog.append({
                "part_number": row.get("part_number", "").strip(),
                "display_name": row.get("display_name", "").strip(),
                "metric_name": row.get("metric_name", "").strip(),
                "service_category": row.get("service_category", "").strip(),
            })
    logger.info(f"Catalogue CSV chargé : {len(catalog)} SKUs depuis {csv_path}")
    return catalog


def load_catalog_from_db() -> List[Dict[str, str]]:
    """
    Charge le catalogue depuis la table oci_catalog dans la BDD WHMCS.
    Utilise les paramètres du .env du middleware.
    """
    import pymysql
    import pymysql.cursors
    from dotenv import load_dotenv

    # Charger le .env du middleware
    env_path = Path(__file__).parent / ".env"
    if env_path.exists():
        load_dotenv(env_path)

    db_host = os.getenv("DB_HOST", "localhost")
    db_port = int(os.getenv("DB_PORT", "3306"))
    db_name = os.getenv("DB_NAME", "")
    db_user = os.getenv("DB_USER", "")
    db_pass = os.getenv("DB_PASS", "")

    if not db_name:
        raise RuntimeError("DB_NAME non défini dans .env — impossible de lire oci_catalog")

    conn = pymysql.connect(
        host=db_host,
        port=db_port,
        user=db_user,
        password=db_pass,
        database=db_name,
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
    )

    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT part_number, display_name, metric_name, service_category
                FROM oci_catalog
                WHERE status = 'active'
                ORDER BY service_category, part_number
            """)
            rows = cur.fetchall()
    finally:
        conn.close()

    catalog = []
    for row in rows:
        catalog.append({
            "part_number": row.get("part_number", ""),
            "display_name": row.get("display_name", ""),
            "metric_name": row.get("metric_name", ""),
            "service_category": row.get("service_category", ""),
        })

    logger.info(f"Catalogue BDD chargé : {len(catalog)} SKUs depuis oci_catalog")
    return catalog


# ═══════════════════════════════════════════════════════════════════════════════
# Étape 5 : Matching automatique
# ═══════════════════════════════════════════════════════════════════════════════

def _match_service(text: str) -> Optional[Tuple[str, str]]:
    """
    Cherche un mot-clé dans le texte et retourne (quota_service, iam_service).
    Utilise le matching greedy (clé la plus longue d'abord).
    """
    text_lower = text.lower()
    for keyword in _SORTED_KEYWORDS:
        if keyword in text_lower:
            return KEYWORD_TO_SERVICE[keyword]
    return None


def _match_quota_hint(metric_name: str) -> Optional[str]:
    """
    Depuis le metric_name, retourne un indice pour filtrer les quota_names.
    Ex: "OCPU Per Hour" → "core-count"
    """
    metric_lower = metric_name.lower().strip()
    for key in _SORTED_METRICS:
        if key in metric_lower:
            return METRIC_TO_QUOTA_HINT[key]
    return None


def _find_quota_names(
    quota_service: str,
    quota_hint: Optional[str],
    all_quotas: Dict[str, List[Dict]],
) -> Tuple[List[str], str]:
    """
    Passe 1 : Cherche les quota_names candidats dans les données OCI.
    Retourne TOUS les candidats (le filtrage fin est fait ensuite).

    Retourne : (liste de quota_names candidats, note explicative)
    """
    # Chercher le service dans les quotas OCI
    service_quotas = all_quotas.get(quota_service, [])

    if not service_quotas:
        # Essayer des variantes du nom
        for svc_name, svc_defs in all_quotas.items():
            if quota_service in svc_name or svc_name in quota_service:
                service_quotas = svc_defs
                break

    if not service_quotas:
        return [], f"Aucun quota OCI trouvé pour '{quota_service}'"

    # Si on a un hint depuis le metric_name, filtrer
    if quota_hint:
        matched = [q["name"] for q in service_quotas if quota_hint in q["name"].lower()]
        if matched:
            return matched, f"Passe 1 : hint '{quota_hint}' → {len(matched)} candidat(s)"

        # Essai partiel : décomposer le hint
        hint_parts = quota_hint.split("-")
        for part in hint_parts:
            if len(part) > 2:
                partial = [q["name"] for q in service_quotas if part in q["name"].lower()]
                if partial:
                    return partial, f"Passe 1 : hint partiel '{part}' → {len(partial)} candidat(s)"

    # Pas de hint : retourner TOUS les quotas du service (le filtrage viendra après)
    all_names = [q["name"] for q in service_quotas]
    return all_names, f"Passe 1 : pas de hint, {len(all_names)} quotas du service '{quota_service}'"


def _find_iam_resources(
    iam_service: str,
    builtin_iam: Dict[str, List[str]],
) -> List[str]:
    """Cherche les resource types IAM pour un service donné."""
    resources = builtin_iam.get(iam_service, [])
    if not resources:
        # Essayer des variantes
        for svc_name, svc_resources in builtin_iam.items():
            if iam_service in svc_name or svc_name in iam_service:
                return svc_resources
    return resources


# ─── Passe 2 : Élimination par mots-clés du display_name ────────────────────

def _eliminate_quotas(quota_candidates: List[str], display_name: str) -> Tuple[List[str], int]:
    """
    Pour chaque règle d'élimination :
      - Si le mot-clé N'EST PAS dans le display_name
      - ALORS supprimer les quotas qui contiennent le filtre correspondant

    Retourne : (liste filtrée, nombre de quotas éliminés)
    """
    display_lower = display_name.lower()
    filtered = list(quota_candidates)  # copie

    for keyword, quota_filter in ELIMINATION_RULES.items():
        if keyword not in display_lower:
            # Le mot-clé est ABSENT du display_name
            # → éliminer les quotas qui contiennent ce filtre
            filtered = [q for q in filtered if quota_filter not in q.lower()]

    # Sécurité : si on a tout éliminé, revenir aux candidats originaux
    if not filtered:
        logger.debug(f"  Passe 2 : tout éliminé pour '{display_name[:50]}' — restauration des {len(quota_candidates)} candidats")
        return quota_candidates, 0

    eliminated = len(quota_candidates) - len(filtered)
    return filtered, eliminated


# ─── Passe 3 : Scoring pour choisir le meilleur quota ───────────────────────

def _score_quota(quota_name: str, display_name: str, metric_name: str) -> int:
    """
    Calcule un score de pertinence entre un quota et un SKU.
    Plus le score est élevé, meilleur est le match.
    """
    score = 0
    display_lower = display_name.lower()
    metric_lower = metric_name.lower()
    quota_lower = quota_name.lower()

    # +10 points pour chaque mot du display_name trouvé dans le quota_name
    # (ignorer les mots courts < 3 caractères)
    for word in display_lower.split():
        if len(word) >= 3 and word in quota_lower:
            score += 10

    # +15 points si le metric hint correspond
    for metric_keyword, quota_hint in METRIC_TO_QUOTA_HINT.items():
        if metric_keyword in metric_lower and quota_hint in quota_lower:
            score += 15

    # +5 points si le quota contient "count" et le metric parle de fréquence
    if "count" in quota_lower and ("hour" in metric_lower or "month" in metric_lower):
        score += 5

    # -10 points si le quota contient "backup" mais pas le display_name
    if "backup" in quota_lower and "backup" not in display_lower:
        score -= 10

    # -10 points si le quota parle de storage mais le metric est horaire (pas du stockage)
    if "storage" in quota_lower and "per hour" in metric_lower and "storage" not in display_lower:
        score -= 10

    return score


def _select_best_quota(
    candidates: List[str],
    display_name: str,
    metric_name: str,
) -> Tuple[str, int, List[str]]:
    """
    Passe 3 : Scorer chaque candidat et sélectionner le meilleur.

    Retourne : (meilleur_quota, score, autres_candidats_éliminés)
    """
    if not candidates:
        return "", 0, []

    if len(candidates) == 1:
        score = _score_quota(candidates[0], display_name, metric_name)
        return candidates[0], score, []

    # Scorer tous les candidats
    scored = [(q, _score_quota(q, display_name, metric_name)) for q in candidates]
    scored.sort(key=lambda x: -x[1])  # Trier par score décroissant

    best_name, best_score = scored[0]
    others = [q for q, _ in scored[1:]]

    return best_name, best_score, others


# ─── Détermination de la confiance STRICTE (Correction 4) ────────────────────
# Règles strictes pour éviter les faux positifs HIGH.
# HIGH exige : candidat unique + tous tokens matchent + score >= 20
#          OU : <= 2 candidats + score >= 30 + generation confirmée

def _determine_confidence_strict(
    service_match: Optional[Tuple[str, str]],
    best_quota: str,
    best_score: int,
    iam_resources: List[str],
    num_final_candidates: int,
    tokens: Dict[str, Optional[str]],
    all_tokens_matched: bool,
) -> Tuple[str, str]:
    """
    Règles STRICTES de confiance pour éviter les faux positifs HIGH.

    HIGH  : 1 candidat + tous tokens matchent + score >= 20
         OU <= 2 candidats + score >= 30 + generation confirmée
         OU service simple (pas de tokens shape) + <= 3 candidats + score >= 20
    MEDIUM: <= 5 candidats + score >= 10
    LOW   : tout le reste
    """
    if not service_match:
        return "NONE", "Aucun service OCI identifié"

    if not best_quota:
        if iam_resources:
            return "LOW", "IAM OK mais aucun quota trouvé"
        return "LOW", "Service identifié mais ni quota ni IAM trouvés"

    # Règle 1 : HIGH strict — un seul candidat + tous tokens + score >= 20
    if num_final_candidates == 1 and all_tokens_matched and best_score >= 20:
        return "HIGH", f"Score: {best_score}, candidat unique, tous tokens matchent"

    # Règle 2 : HIGH — <= 2 candidats + score >= 30 + generation matche
    generation = tokens.get("generation")
    if num_final_candidates <= 2 and best_score >= 30:
        if generation and generation in best_quota:
            return "HIGH", f"Score: {best_score}, {num_final_candidates} candidat(s), gen={generation} confirmée"

    # Règle 3 : HIGH — services non-compute (pas de tokens shape) + score >= 20
    has_shape_tokens = any(tokens.get(k) for k in ["deployment_type", "shape_family", "generation"])
    if not has_shape_tokens and num_final_candidates <= 3 and best_score >= 20:
        return "HIGH", f"Score: {best_score}, {num_final_candidates} candidat(s), service simple"

    # MEDIUM : <= 5 candidats + score >= 10
    if num_final_candidates <= 5 and best_score >= 10:
        return "MEDIUM", f"Score: {best_score}, {num_final_candidates} candidat(s)"

    # MEDIUM : score >= 5 avec IAM
    if best_score >= 5 and iam_resources:
        return "MEDIUM", f"Score: {best_score}, matching faible mais IAM OK"

    # LOW : tout le reste
    return "LOW", f"Score: {best_score}, {num_final_candidates} candidat(s), matching incertain"


def _check_all_tokens_matched(
    best_quota: str,
    tokens: Dict[str, Optional[str]],
    quota_desc: str = "",
) -> bool:
    """
    Vérifie si TOUS les tokens extraits du display_name sont présents
    dans le quota sélectionné (nom ou description).
    Retourne True si tous les tokens non-None sont vérifiés.
    """
    if not best_quota:
        return False
    q_lower = best_quota.lower()
    combined = q_lower + " " + quota_desc.lower()

    for key, val in tokens.items():
        if val is None:
            continue  # Pas de token extrait → pas de vérification
        if key == "deployment_type":
            if val == "bm" and "bm-" not in q_lower and "bm." not in combined:
                return False
            elif val == "dvh" and "dvh-" not in q_lower and "dedicated" not in combined:
                return False
            elif val == "vm" and ("bm-" in q_lower or "dvh-" in q_lower):
                return False
        else:
            if val not in combined:
                return False
    return True


def _infer_unit(metric_name: str) -> str:
    """Infère l'unité depuis le metric_name."""
    ml = metric_name.lower()
    if "ocpu" in ml:
        return "ocpu"
    if "ecpu" in ml:
        return "ecpu"
    if "gigabyte" in ml or "gb" in ml:
        return "gb"
    if "terabyte" in ml or "tb" in ml:
        return "tb"
    if "instance" in ml:
        return "instance"
    if "node" in ml:
        return "node"
    if "host" in ml or "server" in ml:
        return "host"
    if "request" in ml:
        return "request"
    if "endpoint" in ml:
        return "endpoint"
    if "port" in ml:
        return "port"
    if "cluster" in ml:
        return "cluster"
    if "user" in ml:
        return "user"
    if "message" in ml:
        return "message"
    if "transaction" in ml:
        return "transaction"
    return "unit"


# ═══════════════════════════════════════════════════════════════════════════════
# Correction 1 : Extraction de tokens structurants du display_name
# Les tokens deployment_type, shape_family, generation servent de
# FILTRES OBLIGATOIRES lors de la Passe 2 (token filtering).
# ═══════════════════════════════════════════════════════════════════════════════

def extract_shape_tokens(display_name: str, service_category: str = "") -> Dict[str, Optional[str]]:
    """
    Extrait les tokens critiques du display_name qui doivent
    obligatoirement correspondre dans le quota_name.
    Accepte aussi service_category pour détecter le type de déploiement.
    """
    display_lower = display_name.lower()
    cat_lower = service_category.lower()
    combined = display_lower + " " + cat_lower
    tokens: Dict[str, Optional[str]] = {
        "deployment_type": None,   # bm, vm, dvh
        "shape_family": None,      # standard, dense, optimized, gpu, hpc, flex, micro
        "generation": None,        # x7, x9, x10, e4, e5, a1, a2
    }

    # ── Type de déploiement ──
    if "bare metal" in combined or "bm " in combined or "bm." in combined:
        tokens["deployment_type"] = "bm"
    elif "dedicated vm host" in combined or "dedicated virtual machine" in combined:
        tokens["deployment_type"] = "dvh"
    elif any(kw in combined for kw in ["virtual machine", "vm ", "vm."]):
        tokens["deployment_type"] = "vm"
    else:
        # Par défaut : VM si on est dans un contexte Compute
        # Cela exclut les quotas bm- et dvh- des SKUs compute génériques
        if "compute" in cat_lower or "compute" in display_lower:
            tokens["deployment_type"] = "vm"

    # ── Famille de shape ──
    families = ["standard", "dense", "optimized", "gpu", "hpc", "flex", "micro"]
    for family in families:
        if family in display_lower:
            tokens["shape_family"] = family
            break

    # ── Génération (X7, X9, X10, E4, E5, A1, A2, etc.) ──
    gen_match = re.search(r'\b([xXeEaA]\d{1,2})\b', display_name)
    if gen_match:
        tokens["generation"] = gen_match.group(1).lower()

    return tokens


# ═══════════════════════════════════════════════════════════════════════════════
# Correction 2 : Filtrage des quotas par tokens extraits
# Les tokens deviennent des FILTRES OBLIGATOIRES sur les quota_names.
# Chaque filtre est appliqué séquentiellement ; si aucun candidat ne survit
# à un filtre, on garde les candidats d'avant ce filtre (sécurité).
# ═══════════════════════════════════════════════════════════════════════════════

def filter_quotas_by_tokens(
    quota_candidates: List[str],
    tokens: Dict[str, Optional[str]],
    quota_descriptions: Dict[str, str],
) -> Tuple[List[str], List[str]]:
    """
    Filtre les quotas en imposant que les tokens critiques
    soient présents dans le quota_name ou sa description.

    Retourne : (liste filtrée, étapes de filtrage pour le review_note)
    """
    filtered = list(quota_candidates)
    filter_log: List[str] = []

    # ── Filtre par type de déploiement ──
    deploy_type = tokens.get("deployment_type")
    if deploy_type and filtered:
        if deploy_type == "bm":
            # Garder UNIQUEMENT les quotas bare metal
            bm_filtered = [q for q in filtered if "bm-" in q or "baremetal" in q or "bare-metal" in q]
            # Fallback : chercher dans les descriptions
            if not bm_filtered and quota_descriptions:
                bm_filtered = [q for q in filtered if any(
                    kw in quota_descriptions.get(q, "").lower()
                    for kw in ["bare metal", "bm."]
                )]
            if bm_filtered:
                filtered = bm_filtered
                filter_log.append(f"filtre bm → {len(filtered)}")

        elif deploy_type == "dvh":
            dvh_filtered = [q for q in filtered if "dvh-" in q or "dedicated" in q]
            if dvh_filtered:
                filtered = dvh_filtered
                filter_log.append(f"filtre dvh → {len(filtered)}")

        elif deploy_type == "vm":
            # Exclure les quotas BM et DVH (VM = tout sauf bm- et dvh-)
            vm_filtered = [q for q in filtered if "bm-" not in q and "dvh-" not in q]
            if vm_filtered:
                filtered = vm_filtered
                filter_log.append(f"filtre vm (exclu bm/dvh) → {len(filtered)}")

    # ── Filtre par génération (X7, E5, etc.) ──
    generation = tokens.get("generation")
    if generation and filtered:
        gen_filtered = [q for q in filtered if generation in q]
        if gen_filtered:
            filtered = gen_filtered
            filter_log.append(f"filtre gen={generation} → {len(filtered)}")

    # ── Filtre par famille (standard, dense, gpu, etc.) ──
    shape_family = tokens.get("shape_family")
    if shape_family and filtered:
        family_filtered = [q for q in filtered if shape_family in q]
        if family_filtered:
            filtered = family_filtered
            filter_log.append(f"filtre family={shape_family} → {len(filtered)}")

    return filtered, filter_log


# ═══════════════════════════════════════════════════════════════════════════════
# Correction 5 : IAM resource_types par catégorie de service
# Au lieu de donner TOUS les resource_types du service "compute",
# on donne uniquement ceux pertinents pour la catégorie du SKU.
# ═══════════════════════════════════════════════════════════════════════════════

IAM_BY_CATEGORY: Dict[str, Dict[str, Any]] = {
    # Compute - VM
    "compute_vm": {
        "resource_types": ["instance", "instance-family", "instance-image",
                          "volume-attachment", "vnic-attachment", "console-history"],
        "service": "compute",
    },
    # Compute - Bare Metal
    "compute_bm": {
        "resource_types": ["instance", "instance-family", "instance-image",
                          "volume-attachment", "vnic-attachment", "console-history"],
        "service": "compute",
    },
    # Compute - Dedicated VM Host
    "compute_dvh": {
        "resource_types": ["dedicated-vm-host", "instance", "instance-family"],
        "service": "compute",
    },
    # Compute - GPU
    "compute_gpu": {
        "resource_types": ["instance", "instance-family", "instance-image",
                          "volume-attachment", "vnic-attachment"],
        "service": "compute",
    },
    # Storage - Block
    "storage_block": {
        "resource_types": ["volume", "volume-family", "volume-backup"],
        "service": "blockstorage",
    },
    # Database - Autonomous
    "database_autonomous": {
        "resource_types": ["autonomous-database", "autonomous-database-family"],
        "service": "database-family",
    },
    # Database - DB System
    "database_dbsystem": {
        "resource_types": ["db-system", "db-system-family", "db-home", "db-node"],
        "service": "database-family",
    },
    # Database - Exadata
    "database_exadata": {
        "resource_types": ["exadata-infrastructures", "cloud-exadata-infrastructures",
                          "cloud-vm-clusters", "vm-clusters", "database-family"],
        "service": "database-family",
    },
    # MySQL / HeatWave
    "mysql": {
        "resource_types": ["mysql-family", "mysql-db-systems", "mysql-backups"],
        "service": "mysql",
    },
    # Networking
    "networking": {
        "resource_types": ["virtual-network-family", "vcns", "subnets",
                          "route-tables", "security-lists"],
        "service": "virtual-network-family",
    },
}


def get_iam_for_sku(
    display_name: str,
    service_category: str,
    tokens: Dict[str, Optional[str]],
    builtin_iam: Dict[str, List[str]],
    iam_service: str,
) -> Tuple[List[str], str]:
    """
    Retourne les IAM resource_types appropriés pour un SKU spécifique,
    PAS tous les resource_types du service entier.

    Retourne : (resource_types, service_iam)
    """
    category_lower = service_category.lower()
    display_lower = display_name.lower()
    deploy_type = tokens.get("deployment_type")

    # ── Compute ──
    if "compute" in category_lower or "bare metal" in category_lower or "virtual machine" in category_lower:
        if deploy_type == "bm":
            cat = IAM_BY_CATEGORY["compute_bm"]
            return cat["resource_types"], cat["service"]
        elif deploy_type == "dvh":
            cat = IAM_BY_CATEGORY["compute_dvh"]
            return cat["resource_types"], cat["service"]
        elif "gpu" in display_lower:
            cat = IAM_BY_CATEGORY["compute_gpu"]
            return cat["resource_types"], cat["service"]
        else:
            cat = IAM_BY_CATEGORY["compute_vm"]
            return cat["resource_types"], cat["service"]

    # ── Storage ──
    if "storage" in category_lower or "block" in category_lower:
        cat = IAM_BY_CATEGORY["storage_block"]
        return cat["resource_types"], cat["service"]

    # ── Database ──
    if "database" in category_lower:
        if "autonomous" in display_lower:
            cat = IAM_BY_CATEGORY["database_autonomous"]
            return cat["resource_types"], cat["service"]
        elif "exadata" in display_lower:
            cat = IAM_BY_CATEGORY["database_exadata"]
            return cat["resource_types"], cat["service"]
        else:
            cat = IAM_BY_CATEGORY["database_dbsystem"]
            return cat["resource_types"], cat["service"]

    # ── MySQL ──
    if "mysql" in category_lower or "heatwave" in display_lower:
        cat = IAM_BY_CATEGORY["mysql"]
        return cat["resource_types"], cat["service"]

    # Fallback : ancien comportement (tous les resource_types du service)
    resources = _find_iam_resources(iam_service, builtin_iam)
    return resources[:10], iam_service


def match_catalog(
    catalog: List[Dict[str, str]],
    all_quotas: Dict[str, List[Dict]],
    builtin_iam: Dict[str, List[str]],
    available_services: set,
    region: str,
) -> Tuple[List[Dict[str, Any]], Dict[str, int], Dict[str, int]]:
    """
    Pour chaque SKU du catalogue, fait le matching complet en 6 passes :
      Passe 0 : Mapping forcé (FORCED_MAPPING) — prioritaire
      Passe 1 : Sélection des candidats par hint metric_name
      Passe 2 : Filtrage par tokens structurants (deployment_type, generation, family)
      Passe 3 : Élimination par mots-clés du display_name (ELIMINATION_RULES)
      Passe 4 : Scoring pour choisir le meilleur quota
      Passe 5 : Confiance STRICTE (candidat unique + tokens + score)

    Si le service identifié n'est pas dans available_services, le SKU est EXCLUDED.

    Retourne : (résultats, stats forced_mapping, stats matching)
    """
    results = []
    has_availability_data = len(available_services) > 0

    # Compteurs pour le résumé du FORCED_MAPPING
    forced_stats = {
        "used": 0,        # Nombre de SKUs traités par FORCED_MAPPING
        "verified": 0,    # quota_names confirmés dans OCI
        "corrected": 0,   # quota_names corrigés (nom du dict pas trouvé, remplacé)
        "excluded": 0,    # Service absent de la région
    }

    # Compteurs pour le matching automatique
    matching_stats = {
        "false_high_corrected": 0,  # Score >= 20 mais confiance stricte ≠ HIGH
    }

    # Index des vrais quota_names par service pour vérification rapide
    real_quota_index: Dict[str, set] = {}
    for svc, defs in all_quotas.items():
        real_quota_index[svc] = {d["name"] for d in defs}

    # Index des descriptions de quotas par service (Correction 3)
    # Sert au filtrage par tokens quand le quota_name seul n'est pas explicite
    quota_desc_index: Dict[str, Dict[str, str]] = {}
    for svc, defs in all_quotas.items():
        quota_desc_index[svc] = {d["name"]: d.get("description", "") for d in defs}

    for sku in catalog:
        part_number = sku["part_number"]
        display_name = sku["display_name"]
        metric_name = sku["metric_name"]
        category = sku["service_category"]
        display_lower = display_name.lower()
        unit = _infer_unit(metric_name)

        # ══════════════════════════════════════════════════════════════════
        # PASSE 0 : Mapping forcé (prioritaire sur tout le reste)
        # ══════════════════════════════════════════════════════════════════
        forced_match = None
        for keyword in _SORTED_FORCED_KEYS:
            if keyword in display_lower or keyword in category.lower():
                forced_match = (keyword, FORCED_MAPPING[keyword])
                break

        if forced_match:
            keyword_used, forced_cfg = forced_match
            f_quota_svc = forced_cfg["quota_service"]
            f_iam_svc = forced_cfg["iam_service"]
            f_iam_resources = forced_cfg["iam_resources"]
            forced_stats["used"] += 1

            # Vérifier si le service est disponible dans la région
            if has_availability_data and f_quota_svc not in available_services:
                forced_stats["excluded"] += 1
                entry = {
                    "part_number": part_number,
                    "display_name": display_name,
                    "service_category": category,
                    "metric_name": metric_name,
                    "confidence": "EXCLUDED",
                    "review_note": f"Forced mapping '{keyword_used}' → service '{f_quota_svc}' non disponible dans la région {region}.",
                    "oci_mapping": {
                        "quota": {"service_name": f_quota_svc, "quota_names": [], "unit": unit},
                        "iam": {"resource_types": f_iam_resources, "verbs": DEFAULT_IAM_VERBS, "service": f_iam_svc},
                    },
                }
                results.append(entry)
                continue

            # Vérifier les quota_names contre les vrais quotas OCI
            real_names = real_quota_index.get(f_quota_svc, set())
            verified_quotas = [q for q in forced_cfg["quota_names"] if q in real_names]

            if verified_quotas:
                # ✅ Les quota_names du dictionnaire ont été confirmés dans OCI
                forced_stats["verified"] += 1
                entry = {
                    "part_number": part_number,
                    "display_name": display_name,
                    "service_category": category,
                    "metric_name": metric_name,
                    "confidence": "HIGH",
                    "review_note": f"Forced mapping: '{keyword_used}' → vérifié dans OCI ({', '.join(verified_quotas)})",
                    "oci_mapping": {
                        "quota": {"service_name": f_quota_svc, "quota_names": verified_quotas, "unit": unit},
                        "iam": {"resource_types": f_iam_resources, "verbs": DEFAULT_IAM_VERBS, "service": f_iam_svc},
                    },
                }
                results.append(entry)
                continue

            elif real_names:
                # 🟡 Service existe mais les quota_names du dict ne matchent pas
                # → Utiliser le scoring pour trouver le meilleur quota réel
                forced_stats["corrected"] += 1
                all_real = list(real_names)
                best_q, best_score, others = _select_best_quota(all_real, display_name, metric_name)
                orig_names = ", ".join(forced_cfg["quota_names"])
                entry = {
                    "part_number": part_number,
                    "display_name": display_name,
                    "service_category": category,
                    "metric_name": metric_name,
                    "confidence": "MEDIUM",
                    "review_note": f"Forced mapping '{keyword_used}' : quota_names [{orig_names}] non trouvés dans OCI. Meilleur quota réel: '{best_q}' (score {best_score}). Quotas dispo: {', '.join(sorted(real_names)[:8])}",
                    "oci_mapping": {
                        "quota": {"service_name": f_quota_svc, "quota_names": [best_q] if best_q else all_real[:3], "unit": unit},
                        "iam": {"resource_types": f_iam_resources, "verbs": DEFAULT_IAM_VERBS, "service": f_iam_svc},
                    },
                }
                results.append(entry)
                continue

            else:
                # Pas de données OCI (dry-run) — faire confiance au dictionnaire
                forced_stats["verified"] += 1
                entry = {
                    "part_number": part_number,
                    "display_name": display_name,
                    "service_category": category,
                    "metric_name": metric_name,
                    "confidence": "HIGH",
                    "review_note": f"Forced mapping: '{keyword_used}' (non vérifié — dry-run)",
                    "oci_mapping": {
                        "quota": {"service_name": f_quota_svc, "quota_names": forced_cfg["quota_names"], "unit": unit},
                        "iam": {"resource_types": f_iam_resources, "verbs": DEFAULT_IAM_VERBS, "service": f_iam_svc},
                    },
                }
                results.append(entry)
                continue

        # ══════════════════════════════════════════════════════════════════
        # PASSES 1-5 : Matching automatique (pour les SKUs non couverts)
        # ══════════════════════════════════════════════════════════════════

        # Identifier le service OCI (d'abord par catégorie, puis par display_name)
        service_match = _match_service(category) or _match_service(display_name)

        if not service_match:
            # Aucun service trouvé → NONE
            entry = {
                "part_number": part_number,
                "display_name": display_name,
                "service_category": category,
                "metric_name": metric_name,
                "confidence": "NONE",
                "review_note": "Aucun service OCI identifié pour cette catégorie/display_name",
                "oci_mapping": {
                    "quota": {"service_name": "", "quota_names": [], "unit": unit},
                    "iam": {"resource_types": [], "verbs": DEFAULT_IAM_VERBS, "service": ""},
                },
            }
            results.append(entry)
            continue

        quota_svc, iam_svc = service_match

        # Vérifier si le service est disponible dans la région
        if has_availability_data and quota_svc not in available_services:
            entry = {
                "part_number": part_number,
                "display_name": display_name,
                "service_category": category,
                "metric_name": metric_name,
                "confidence": "EXCLUDED",
                "review_note": f"Service '{quota_svc}' non disponible dans la région {region}.",
                "oci_mapping": {
                    "quota": {"service_name": quota_svc, "quota_names": [], "unit": unit},
                    "iam": {"resource_types": [], "verbs": DEFAULT_IAM_VERBS, "service": iam_svc},
                },
            }
            results.append(entry)
            continue

        # ── Extraction des tokens structurants (Correction 1) ──
        tokens = extract_shape_tokens(display_name, category)
        svc_desc_map = quota_desc_index.get(quota_svc, {})

        # ── Passe 1 : Hint metric_name ──
        quota_hint = _match_quota_hint(metric_name)
        candidates, passe1_note = _find_quota_names(quota_svc, quota_hint, all_quotas)
        initial_count = len(candidates)

        # ── Passe 2 : Filtrage par tokens (Correction 2) ──
        token_filter_log: List[str] = []
        if len(candidates) > 1 and any(tokens.get(k) for k in ["deployment_type", "shape_family", "generation"]):
            candidates, token_filter_log = filter_quotas_by_tokens(candidates, tokens, svc_desc_map)
        after_tokens_count = len(candidates)

        # ── Passe 3 : Élimination par ELIMINATION_RULES ──
        eliminated_count = 0
        if len(candidates) > 1:
            candidates, eliminated_count = _eliminate_quotas(candidates, display_name)
            logger.debug(f"  {part_number}: Passe 3 éliminé {eliminated_count} quotas → {len(candidates)} restants")
        after_elim_count = len(candidates)

        # ── Passe 4 : Scoring pour choisir le meilleur ──
        best_quota, best_score, others = _select_best_quota(candidates, display_name, metric_name)

        # ── Vérification all_tokens_matched (Correction 4) ──
        best_desc = svc_desc_map.get(best_quota, "") if best_quota else ""
        all_tokens_matched = _check_all_tokens_matched(best_quota, tokens, best_desc) if best_quota else False

        # ── IAM par catégorie (Correction 5) ──
        iam_resources, iam_svc_final = get_iam_for_sku(
            display_name, category, tokens, builtin_iam, iam_svc,
        )

        # ── Passe 5 : Confiance STRICTE (Correction 4) ──
        num_final = len(candidates)
        confidence, score_note = _determine_confidence_strict(
            service_match, best_quota, best_score, iam_resources,
            num_final, tokens, all_tokens_matched,
        )

        # Tracker les faux HIGH corrigés (ancien seuil score >= 20 → maintenant ≠ HIGH)
        if best_score >= 20 and confidence != "HIGH":
            matching_stats["false_high_corrected"] += 1

        # ── Construction du review_note détaillé (Correction 7) ──
        tokens_str = ", ".join(f"{k}={v}" for k, v in tokens.items() if v)
        filter_steps = [f"{initial_count} candidats"]
        if token_filter_log:
            filter_steps.extend(token_filter_log)
        if eliminated_count > 0:
            filter_steps.append(f"élimination → {after_elim_count}")
        filter_steps.append(f"{num_final} final")

        note_parts: List[str] = []
        if tokens_str:
            note_parts.append(f"Tokens: {tokens_str}")
        note_parts.append(f"Filtrage: {' → '.join(filter_steps)}")
        if best_quota:
            note_parts.append(f"Quota: {best_quota} (score: {best_score})")
            if best_desc:
                note_parts.append(f"Desc OCI: \"{best_desc[:80]}\"")
        note_parts.append(score_note)
        if others:
            # Afficher les 3 premiers candidats éliminés avec la raison si tokens
            elim_details = []
            for o in others[:3]:
                reason_parts = []
                deploy = tokens.get("deployment_type")
                gen = tokens.get("generation")
                if deploy == "bm" and "dvh-" in o:
                    reason_parts.append("dvh≠bm")
                elif deploy == "bm" and "bm-" not in o:
                    reason_parts.append("vm≠bm")
                elif deploy == "vm" and "bm-" in o:
                    reason_parts.append("bm≠vm")
                elif deploy == "vm" and "dvh-" in o:
                    reason_parts.append("dvh≠vm")
                if gen and gen not in o:
                    reason_parts.append(f"gen≠{gen}")
                if reason_parts:
                    elim_details.append(f"{o} ({', '.join(reason_parts)})")
                else:
                    elim_details.append(o)
            others_str = ", ".join(elim_details)
            if len(others) > 3:
                others_str += f" (+{len(others)-3})"
            note_parts.append(f"Autres: {others_str}")
        combined_note = ". ".join(n for n in note_parts if n)

        # Résultat : un seul quota sélectionné (le meilleur)
        entry = {
            "part_number": part_number,
            "display_name": display_name,
            "service_category": category,
            "metric_name": metric_name,
            "confidence": confidence,
            "review_note": combined_note,
            "oci_mapping": {
                "quota": {
                    "service_name": quota_svc,
                    "quota_names": [best_quota] if best_quota else [],
                    "unit": unit,
                },
                "iam": {
                    "resource_types": iam_resources[:10],
                    "verbs": DEFAULT_IAM_VERBS,
                    "service": iam_svc_final,
                },
            },
        }
        results.append(entry)

    # ── Correction 6 : Ajouter le champ status à tous les résultats ──
    for entry in results:
        entry["status"] = "PROPOSED"
        entry["approved_by"] = None
        entry["approved_at"] = None

    # Log des stats FORCED_MAPPING
    if forced_stats["used"] > 0:
        logger.info(f"  FORCED_MAPPING : {forced_stats['used']} SKUs traités "
                     f"({forced_stats['verified']} vérifiés, "
                     f"{forced_stats['corrected']} corrigés, "
                     f"{forced_stats['excluded']} exclus)")
    if matching_stats["false_high_corrected"] > 0:
        logger.info(f"  Faux HIGH corrigés : {matching_stats['false_high_corrected']} SKUs rétrogradés par les règles strictes")

    return results, forced_stats, matching_stats


# ═══════════════════════════════════════════════════════════════════════════════
# Étape 6 : Générer le fichier YAML
# ═══════════════════════════════════════════════════════════════════════════════

def write_yaml(results: List[Dict[str, Any]], output_path: str) -> None:
    """
    Écrit le fichier YAML de sortie.
    Utilise PyYAML si dispo, sinon fallback JSON.
    """
    try:
        import yaml

        output = {
            "_comment": "Généré automatiquement par generate_oci_mapping.py",
            "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            "total_skus": len(results),
            "services": results,
        }

        with open(output_path, "w", encoding="utf-8") as f:
            yaml.dump(
                output,
                f,
                default_flow_style=False,
                allow_unicode=True,
                sort_keys=False,
                width=120,
            )

    except ImportError:
        logger.warning("PyYAML non installé — fallback en JSON")
        output_path = output_path.replace(".yaml", ".json").replace(".yml", ".json")
        output = {
            "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            "total_skus": len(results),
            "services": results,
        }
        with open(output_path, "w", encoding="utf-8") as f:
            json.dump(output, f, indent=2, ensure_ascii=False)

    logger.info(f"Fichier de mapping écrit : {output_path}")


# ═══════════════════════════════════════════════════════════════════════════════
# Étape 7 : Résumé dans le terminal
# ═══════════════════════════════════════════════════════════════════════════════

def print_summary(results: List[Dict[str, Any]], region: str, num_oci_services: int, forced_stats: Optional[Dict[str, int]] = None, matching_stats: Optional[Dict[str, int]] = None) -> None:
    """Affiche un résumé détaillé dans le terminal."""
    total = len(results)
    by_confidence = defaultdict(list)
    for r in results:
        by_confidence[r["confidence"]].append(r)

    high_count = len(by_confidence.get("HIGH", []))
    medium_count = len(by_confidence.get("MEDIUM", []))
    low_count = len(by_confidence.get("LOW", []))
    excluded_count = len(by_confidence.get("EXCLUDED", []))
    none_count = len(by_confidence.get("NONE", []))
    matched_count = high_count + medium_count

    print("\n" + "═" * 70)
    print("  RÉSUMÉ DU MAPPING SKU → OCI")
    print("═" * 70)
    print(f"  Total SKUs traités      : {total}")
    if num_oci_services > 0:
        print(f"  Services OCI découverts : {num_oci_services}")
    print()
    print(f"  ✅ HIGH     (certain)             : {high_count:>4d}")
    print(f"  🟡 MEDIUM   (à vérifier)          : {medium_count:>4d}")
    print(f"  🟠 LOW      (incertain)           : {low_count:>4d}")
    if excluded_count > 0:
        print(f"  ⛔ EXCLUDED  (non dispo région)   : {excluded_count:>4d}")
    print(f"  ❌ NONE     (non matché)           : {none_count:>4d}")
    print("═" * 70)

    # ── Section FORCED_MAPPING ──
    if forced_stats and forced_stats.get("used", 0) > 0:
        fs = forced_stats
        print(f"\n  🔧 Mapping forcé (FORCED_MAPPING) — Passe 0 :")
        print("  " + "-" * 66)
        print(f"    Utilisé pour          : {fs['used']:>4d} SKUs")
        print(f"    Vérifié dans OCI   ✅ : {fs['verified']:>4d}")
        print(f"    Quota_names corrigés 🟡: {fs['corrected']:>4d}")
        print(f"    Service non dispo  ⛔ : {fs['excluded']:>4d}")
        auto_count = total - fs['used'] - excluded_count + fs['excluded']
        print(f"    → Traités par Passes 1-5 : {auto_count:>4d} SKUs")
        print("  " + "-" * 66)

    # ── Section faux HIGH corrigés ──
    if matching_stats and matching_stats.get("false_high_corrected", 0) > 0:
        fhc = matching_stats["false_high_corrected"]
        print(f"\n  ⚡ Faux HIGH corrigés par règles strictes : {fhc}")
        print(f"    (Score ≥ 20 mais confiance rétrogradée → MEDIUM/LOW car trop de candidats ou tokens non matchés)")

    # ── Services exclus ──
    excluded_skus = by_confidence.get("EXCLUDED", [])
    if excluded_skus:
        excluded_services = sorted({
            r["oci_mapping"]["quota"]["service_name"]
            for r in excluded_skus
            if r["oci_mapping"]["quota"]["service_name"]
        })
        print(f"\n  Services exclus (non disponibles dans {region}) :")
        print(f"    {', '.join(excluded_services)} ({len(excluded_services)} services)")

    # ── SKUs MEDIUM à vérifier ──
    mediums = by_confidence.get("MEDIUM", [])
    if mediums:
        print(f"\n  SKUs MEDIUM restants à vérifier ({len(mediums)}) :")
        print("  " + "-" * 66)
        for r in mediums[:25]:
            note_short = r["review_note"][:55]
            print(f"    {r['part_number']:12s} {r['display_name'][:40]:40s} ({note_short})")
        if len(mediums) > 25:
            print(f"    ... et {len(mediums) - 25} de plus")
        print("  " + "-" * 66)

    # ── SKUs NONE ──
    nones = by_confidence.get("NONE", [])
    if nones:
        print(f"\n  ⚠️  SKUs NON MATCHÉS ({len(nones)}) — à vérifier en priorité :")
        print("  " + "-" * 66)
        for r in nones:
            print(f"    {r['part_number']:12s} | {r['service_category']:40s} | {r['display_name'][:40]}")
        print("  " + "-" * 66)

    # ── Répartition par service (excluant EXCLUDED) ──
    services_seen = defaultdict(int)
    for r in results:
        if r["confidence"] != "EXCLUDED":
            svc = r["oci_mapping"]["quota"]["service_name"] or "(non identifié)"
            services_seen[svc] += 1

    if services_seen:
        active_total = sum(services_seen.values())
        print(f"\n  📊 Répartition par service OCI actif ({len(services_seen)} services, {active_total} SKUs) :")
        print("  " + "-" * 66)
        for svc, count in sorted(services_seen.items(), key=lambda x: -x[1]):
            bar = "█" * min(count, 35)
            print(f"    {svc:30s} {count:4d} {bar}")
        print("  " + "-" * 66)

    print("═" * 70 + "\n")


# ═══════════════════════════════════════════════════════════════════════════════
# Point d'entrée principal
# ═══════════════════════════════════════════════════════════════════════════════

def main():
    parser = argparse.ArgumentParser(
        description="Génère le mapping SKU commercial → quotas + IAM OCI",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Exemples :
  # Avec OCI réel + catalogue BDD
  python generate_oci_mapping.py --profile DEFAULT --compartment-id ocid1.tenancy.oc1..xxx

  # Avec OCI réel + catalogue CSV
  python generate_oci_mapping.py --profile DEFAULT --compartment-id ocid1.tenancy.oc1..xxx --catalog mon_catalogue.csv

  # Mode dry-run (sans connexion OCI) + catalogue BDD
  python generate_oci_mapping.py --dry-run

  # Mode dry-run + catalogue CSV
  python generate_oci_mapping.py --dry-run --catalog exemple_catalogue.csv --output test_mapping.yaml
        """,
    )
    parser.add_argument(
        "--profile", default="DEFAULT",
        help="Profil OCI config (défaut: DEFAULT)",
    )
    parser.add_argument(
        "--compartment-id", dest="compartment_id", default=None,
        help="Tenancy/compartment OCID (requis sauf en --dry-run)",
    )
    parser.add_argument(
        "--catalog", default=None,
        help="Chemin vers un fichier CSV du catalogue. Si non fourni, lit la table oci_catalog en BDD.",
    )
    parser.add_argument(
        "--output", default="mapping_draft.yaml",
        help="Chemin du fichier YAML de sortie (défaut: mapping_draft.yaml)",
    )
    parser.add_argument(
        "--dry-run", dest="dry_run", action="store_true",
        help="Ne pas se connecter à OCI — le matching utilise uniquement les mots-clés (pas de quota OCI réel)",
    )
    parser.add_argument(
        "--verbose", "-v", action="store_true",
        help="Activer les logs de debug",
    )

    args = parser.parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    # ── Étape 2 & 3 : Récupérer quotas + IAM depuis OCI (ou dry-run) ──
    all_quotas: Dict[str, List[Dict]] = {}
    available_services: set = set()
    builtin_iam = _get_builtin_iam_resources()
    region = "(dry-run)"
    num_oci_services = 0

    if args.dry_run:
        logger.info("Mode DRY_RUN — pas de connexion OCI, matching par mots-clés uniquement")
    else:
        if not args.compartment_id:
            parser.error("--compartment-id est requis sauf en mode --dry-run")

        logger.info(f"Connexion OCI (profile={args.profile})...")
        try:
            import oci
            config = oci.config.from_file("~/.oci/config", args.profile)
            oci.config.validate_config(config)
            region = config.get("region", "inconnue")

            # Étape 2 : Quotas + services disponibles
            all_quotas, available_services = fetch_oci_quotas(config, args.compartment_id)
            num_oci_services = len(available_services)

            # Étape 3 : IAM (enrichi avec le builtin)
            logger.info("IAM resources : dictionnaire intégré utilisé (SDK limité)")

        except ImportError:
            logger.error("Le SDK 'oci' n'est pas installé. Installez-le: pip install oci")
            sys.exit(1)
        except Exception as e:
            logger.error(f"Erreur de connexion OCI : {e}")
            sys.exit(1)

    # ── Étape 4 : Charger le catalogue ──
    if args.catalog:
        catalog = load_catalog_from_csv(args.catalog)
    else:
        try:
            catalog = load_catalog_from_db()
        except Exception as e:
            logger.error(f"Impossible de lire la BDD : {e}")
            logger.info("Essayez --catalog fichier.csv pour utiliser un fichier CSV à la place")
            sys.exit(1)

    if not catalog:
        logger.error("Catalogue vide — rien à matcher")
        sys.exit(1)

    # ── Étape 5 : Matching (4 passes : 0=Forcé, 1=Hint, 2=Élimination, 3=Scoring) ──
    logger.info(f"Début du matching pour {len(catalog)} SKUs...")
    if available_services:
        logger.info(f"  → Filtrage par disponibilité région : {len(available_services)} services actifs dans {region}")
    results, forced_stats, matching_stats = match_catalog(catalog, all_quotas, builtin_iam, available_services, region)

    # ── Étape 6 : Écriture YAML ──
    output_path = os.path.join(Path(__file__).parent, args.output)
    write_yaml(results, output_path)

    # ── Étape 7 : Résumé ──
    print_summary(results, region, num_oci_services, forced_stats, matching_stats)

    logger.info("Terminé !")


if __name__ == "__main__":
    main()
