"""Capture logical/physical plan text for a representative Gold query."""
from pathlib import Path
from pyspark.sql import functions as F

from performance.performance_config import (
    FACT_TABLES, PERFORMANCE_OUTPUT_DIR, ensure_output_dirs
)

def run_execution_plan_analysis(spark):
    ensure_output_dirs()
    df = spark.read.parquet(str(FACT_TABLES["fact_purchase_orders"]))
    query = (
        df.filter(F.col("quantity") > 10)
          .select("po_id", "quantity", "unit_price", "order_value")
    )

    # Trigger planning and retain a human-readable explain output.
    query.count()
    plan_path = PERFORMANCE_OUTPUT_DIR / "purchase_orders_execution_plan.txt"
    plan_text = query._jdf.queryExecution().toString()
    plan_path.write_text(plan_text, encoding="utf-8")

    print("\nEXECUTION PLAN ANALYSIS")
    query.explain(mode="formatted")
    return {
        "experiment": "spark_execution_plan",
        "source_table": "fact_purchase_orders",
        "filter": "quantity > 10",
        "selected_columns": ["po_id", "quantity", "unit_price", "order_value"],
        "plan_file": str(plan_path.relative_to(plan_path.parents[1])).replace("\\", "/"),
        "plan_captured": plan_path.exists()
    }
