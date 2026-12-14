"""Demonstrate predicate pushdown and column pruning on Gold shipments."""
from pyspark.sql import functions as F
from performance.performance_config import FACT_TABLES

def run_query_optimization(spark):
    df = spark.read.parquet(str(FACT_TABLES["fact_shipments"]))

    # Baseline: scan all columns and materialize all records.
    baseline_count = df.count()

    # Optimized query: filter early and select only columns needed downstream.
    optimized = (
        df.filter(F.col("shipment_status") == "DELIVERED")
          .select("shipment_id", "shipment_status", "delivery_duration_days")
    )
    optimized_count = optimized.count()

    print("\nQUERY OPTIMIZATION")
    print(f"Baseline source rows: {baseline_count}")
    print(f"Filtered delivered rows: {optimized_count}")
    print("\nOptimized query plan (formatted):")
    optimized.explain(mode="formatted")

    return {
        "experiment": "predicate_pushdown_and_column_pruning",
        "source_table": "fact_shipments",
        "baseline_rows": baseline_count,
        "filtered_rows": optimized_count,
        "selected_columns": [
            "shipment_id", "shipment_status", "delivery_duration_days"
        ],
        "techniques": ["predicate_filtering", "column_pruning"],
        "note": "Inspect the physical plan for pushed filters and read schema."
    }
