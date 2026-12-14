
from pathlib import Path
import sys

# Project root directory
PROJECT_ROOT = Path(__file__).resolve().parent.parent

PYTHON_EXECUTABLE = sys.executable

# Existing layer scripts
BRONZE_SCRIPT = (
    PROJECT_ROOT / "ingestion" / "batch" / "bronze_ingestion.py"
)

SILVER_SCRIPT = (
    PROJECT_ROOT / "transformations" / "silver" /
    "silver_transformation.py"
)

GOLD_SCRIPT = (
    PROJECT_ROOT / "transformations" / "gold" /
    "gold_transformation.py"
)

# Monitoring directories
MONITORING_ROOT = PROJECT_ROOT / "monitoring"

PIPELINE_LOG_DIR = MONITORING_ROOT / "pipeline_logs"

PIPELINE_AUDIT_DIR = MONITORING_ROOT / "pipeline_audit"

PIPELINE_AUDIT_FILE = (
    PIPELINE_AUDIT_DIR / "master_pipeline_audit.json"
)

PIPELINE_NAME = "SUPPLYCHAIN360_MASTER_PIPELINE"

PROJECT_NAME = "SupplyChain360 AWS"

# Sequential execution order
PIPELINE_STAGES = [
    {
        "name": "BRONZE_INGESTION",
        "script": BRONZE_SCRIPT
    },
    {
        "name": "SILVER_TRANSFORMATION",
        "script": SILVER_SCRIPT
    },
    {
        "name": "GOLD_TRANSFORMATION",
        "script": GOLD_SCRIPT
    }
]
