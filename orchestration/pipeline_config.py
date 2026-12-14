
"""
SupplyChain360 AWS - Central Pipeline Configuration
"""

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
PYTHON_EXECUTABLE = sys.executable

PROJECT_NAME = "SupplyChain360 AWS"
PIPELINE_NAME = "SUPPLYCHAIN360_MASTER_PIPELINE"

MONITORING_ROOT = PROJECT_ROOT / "monitoring"
PIPELINE_LOG_DIR = MONITORING_ROOT / "pipeline_logs"
PIPELINE_AUDIT_DIR = MONITORING_ROOT / "pipeline_audit"
PIPELINE_AUDIT_FILE = PIPELINE_AUDIT_DIR / "master_pipeline_audit.json"

ALERT_DIR = MONITORING_ROOT / "alerts"
ALERT_FILE = ALERT_DIR / "pipeline_alerts.jsonl"

METRICS_DIR = MONITORING_ROOT / "metrics"
METRICS_FILE = METRICS_DIR / "pipeline_execution_metrics.json"

# Maximum additional attempts after the first attempt.
MAX_RETRIES = 1
RETRY_DELAY_SECONDS = 5

# Only errors matching these patterns are considered transient.
# Do not retry every failure: ingestion and transformation jobs
# may have side effects if executed repeatedly.
TRANSIENT_ERROR_PATTERNS = [
    "timed out",
    "timeout",
    "temporarily unavailable",
    "temporary failure",
    "connection reset",
    "connection aborted",
    "connection refused",
    "service unavailable",
    "too many requests",
    "throttling",
    "http 503",
    "http 429",
]

PIPELINE_STAGES = [
    {
        "name": "BRONZE_INGESTION",
        "execution_type": "script",
        "target": PROJECT_ROOT / "ingestion" / "batch" / "bronze_ingestion.py",
    },
    {
        "name": "SILVER_TRANSFORMATION",
        "execution_type": "script",
        "target": PROJECT_ROOT / "transformations" / "silver" / "silver_transformation.py",
    },
    {
        "name": "GOLD_TRANSFORMATION",
        "execution_type": "module",
        "target": "transformations.gold.gold_transformation",
    },
]
