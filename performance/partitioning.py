"""Demonstrate Parquet partitioning without modifying Gold source tables."""
import json
from datetime import datetime, timezone

from pyspark.sql import functions as F

from performance.performance_config import (
    FACT_TABLES, PERFORMANCE_OUTPUT_DIR, ensure_output_dirs
)

def run_partitioning(spark):
    ensure_output_dirs()
    source = FACT_TABLES["fact_purchase_orders"]
    output = PERFORMANCE_OUTPUT_DIR / "partitioned_purchase_orders"

    df = spark.read.parquet(str(source))
    total_rows = df.count()

    # `status` is a low-cardinality business column in this sample.
    # This is a demonstration; production partition keys must be selected
    # after considering data volume, skew, query patterns and partition size.
    (df.write.mode("overwrite")
       .option("compression", "snappy")
       .partitionBy("status")
       .parquet(str(output)))

    reread = spark.read.parquet(str(output))
    partitioned_rows = reread.count()

    result = {
        "experiment": "parquet_partitioning",
        "source_table": "fact_purchase_orders",
        "partition_column": "status",
        "source_rows": total_rows,
        "partitioned_rows": partitioned_rows,
        "row_count_reconciled": total_rows == partitioned_rows,
        "output_path": str(output.relative_to(output.parents[1])).replace("\\", "/"),
        "execution_timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "note": "Local demonstration only; Gold source data was not modified."
    }
    if not result["row_count_reconciled"]:
        raise RuntimeError("Partitioned output row count does not match source.")
    print("\nPARTITIONING EXPERIMENT")
    print(json.dumps(result, indent=2))
    return result
