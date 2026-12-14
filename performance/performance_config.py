"""Shared configuration for the local PySpark performance module."""
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
GOLD_FACTS_DIR = PROJECT_ROOT / "data_lake" / "gold" / "facts"
PERFORMANCE_OUTPUT_DIR = PROJECT_ROOT / "performance" / "output"
REPORT_DIR = PROJECT_ROOT / "monitoring" / "performance"

FACT_TABLES = {
    "fact_purchase_orders": GOLD_FACTS_DIR / "fact_purchase_orders",
    "fact_inventory": GOLD_FACTS_DIR / "fact_inventory",
    "fact_shipments": GOLD_FACTS_DIR / "fact_shipments",
    "fact_shipment_events": GOLD_FACTS_DIR / "fact_shipment_events",
}

def ensure_output_dirs():
    PERFORMANCE_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
