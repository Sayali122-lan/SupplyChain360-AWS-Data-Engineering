"""Run all SupplyChain360 local performance experiments and save a JSON report."""
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession

from performance.performance_config import (
    FACT_TABLES, REPORT_DIR, ensure_output_dirs
)
from performance.partitioning import run_partitioning
from performance.query_optimization import run_query_optimization
from performance.caching_benchmark import run_caching_benchmark
from performance.execution_plan_analysis import run_execution_plan_analysis

def validate_inputs():
    missing = [name for name, path in FACT_TABLES.items() if not path.exists()]
    if missing:
        formatted = "\n".join(f" - {name}: {FACT_TABLES[name]}" for name in missing)
        raise FileNotFoundError(
            "Required Gold fact tables are missing:\n" + formatted +
            "\nRun the existing Gold transformation before this module."
        )

def main():
    ensure_output_dirs()
    validate_inputs()

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("SupplyChain360_Performance_Engineering")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.parquet.filterPushdown", "true")
        .config("spark.sql.parquet.enableVectorizedReader", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    results = []
    started = datetime.now(timezone.utc)
    try:
        print("=" * 72)
        print("SUPPLYCHAIN360 AWS - PERFORMANCE ENGINEERING")
        print("=" * 72)

        results.append(run_partitioning(spark))
        results.append(run_query_optimization(spark))
        results.append(run_caching_benchmark(spark))
        results.append(run_execution_plan_analysis(spark))

        report = {
            "project": "SupplyChain360 AWS",
            "module": "Performance Engineering",
            "execution_timestamp_utc": started.isoformat(),
            "experiments": results,
            "experiment_count": len(results),
            "overall_status": (
                "SUCCESS" if all(
                    item.get("row_count_reconciled", True)
                    and item.get("record_counts_reconciled", True)
                    and item.get("plan_captured", True)
                    for item in results
                ) else "FAILED"
            ),
            "scope": "Local PySpark performance demonstrations; no AWS resources used."
        }
        report_path = REPORT_DIR / "performance_benchmark_report.json"
        report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")

        print("\n" + "=" * 72)
        print("PERFORMANCE ENGINEERING SUMMARY")
        print("=" * 72)
        print(f"Experiments executed : {len(results)}")
        print(f"Overall status       : {report['overall_status']}")
        print(f"Report               : {report_path}")
        print("=" * 72)

        if report["overall_status"] != "SUCCESS":
            raise RuntimeError("One or more performance experiments failed.")
    finally:
        spark.stop()

if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"\nPERFORMANCE ENGINEERING FAILED: {exc}", file=sys.stderr)
        raise
