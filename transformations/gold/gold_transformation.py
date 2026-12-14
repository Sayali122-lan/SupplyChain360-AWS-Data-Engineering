
"""
SupplyChain360 AWS
GOLD LAYER - MASTER TRANSFORMATION ORCHESTRATION

Execution sequence:
1. Build dimension tables.
2. Build fact tables.
3. Run Gold data quality validation.
4. Generate Gold audit report.

The master pipeline stops if a validation or audit fails.
"""

from datetime import datetime, timezone

from pyspark.sql import SparkSession

from transformations.gold.dimension_transformation import (
    build_all_dimensions
)

from transformations.gold.fact_transformation import (
    build_all_facts
)

from transformations.gold.gold_audit import (
    run_gold_audit
)


# ============================================================
# PROJECT CONFIGURATION
# ============================================================

PROJECT_NAME = "SupplyChain360 AWS"

PIPELINE_NAME = "GOLD_MASTER_TRANSFORMATION"


# ============================================================
# MASTER GOLD PIPELINE
# ============================================================

def run_gold_transformation(spark):

    start_time = datetime.now(timezone.utc)

    print("\n")
    print("=" * 80)
    print(f"{PROJECT_NAME} - GOLD MASTER TRANSFORMATION")
    print("=" * 80)

    print(f"Pipeline       : {PIPELINE_NAME}")
    print(f"Execution time : {start_time.isoformat()}")

    pipeline_status = "FAILED"

    try:

        # ----------------------------------------------------
        # STEP 1 - DIMENSION TRANSFORMATION
        # ----------------------------------------------------

        print("\n")
        print("=" * 80)
        print("STEP 1 - GOLD DIMENSION TRANSFORMATION")
        print("=" * 80)

        dimensions = build_all_dimensions(spark)

        if len(dimensions) != 5:
            raise RuntimeError(
                "Expected 5 Gold dimensions. "
                f"Created {len(dimensions)}."
            )

        dimension_counts = {
            name: df.count()
            for name, df in dimensions.items()
        }

        print("\nDimension transformation completed.")

        for name, count in dimension_counts.items():
            print(f"{name:<30} {count:>10} records")

        # ----------------------------------------------------
        # STEP 2 - FACT TRANSFORMATION
        # ----------------------------------------------------

        print("\n")
        print("=" * 80)
        print("STEP 2 - GOLD FACT TRANSFORMATION")
        print("=" * 80)

        facts = build_all_facts(spark)

        if len(facts) != 4:
            raise RuntimeError(
                "Expected 4 Gold fact tables. "
                f"Created {len(facts)}."
            )

        fact_counts = {
            name: df.count()
            for name, df in facts.items()
        }

        print("\nFact transformation completed.")

        for name, count in fact_counts.items():
            print(f"{name:<30} {count:>10} records")

        # ----------------------------------------------------
        # STEP 3 - GOLD DATA QUALITY AND AUDIT
        # ----------------------------------------------------

        print("\n")
        print("=" * 80)
        print("STEP 3 - GOLD DATA QUALITY AND AUDIT")
        print("=" * 80)

        # run_gold_audit executes the Gold quality checks,
        # source reconciliation and JSON audit generation.

        audit_report = run_gold_audit(spark)

        if audit_report["overall_status"] != "SUCCESS":
            raise RuntimeError(
                "Gold audit failed. "
                "Review the audit report."
            )

        quality_summary = (
            audit_report["data_quality_summary"]
        )

        if quality_summary["failed_checks"] != 0:
            raise RuntimeError(
                "Gold data quality validation contains failures."
            )

        # ----------------------------------------------------
        # STEP 4 - FINAL PIPELINE SUMMARY
        # ----------------------------------------------------

        pipeline_status = "SUCCESS"

        end_time = datetime.now(timezone.utc)

        duration_seconds = (
            end_time - start_time
        ).total_seconds()

        total_dimension_records = sum(
            dimension_counts.values()
        )

        total_fact_records = sum(
            fact_counts.values()
        )

        print("\n")
        print("=" * 80)
        print("GOLD MASTER TRANSFORMATION SUMMARY")
        print("=" * 80)

        print(f"Project                  : {PROJECT_NAME}")
        print(f"Pipeline                 : {PIPELINE_NAME}")

        print(
            f"Dimension tables         : {len(dimensions)}"
        )

        print(
            f"Dimension records        : {total_dimension_records}"
        )

        print(
            f"Fact tables              : {len(facts)}"
        )

        print(
            f"Fact records             : {total_fact_records}"
        )

        print(
            f"Quality checks passed    : "
            f"{quality_summary['passed_checks']}"
        )

        print(
            f"Quality checks failed    : "
            f"{quality_summary['failed_checks']}"
        )

        print(
            f"Execution duration       : "
            f"{duration_seconds:.2f} seconds"
        )

        print(f"Overall status           : {pipeline_status}")

        print("=" * 80)

        print("\nGOLD MASTER PIPELINE COMPLETED SUCCESSFULLY.")

        return {
            "project": PROJECT_NAME,
            "pipeline": PIPELINE_NAME,
            "execution_start": start_time.isoformat(),
            "execution_end": end_time.isoformat(),
            "duration_seconds": duration_seconds,
            "dimension_counts": dimension_counts,
            "fact_counts": fact_counts,
            "quality_checks_passed": (
                quality_summary["passed_checks"]
            ),
            "quality_checks_failed": (
                quality_summary["failed_checks"]
            ),
            "overall_status": pipeline_status
        }

    except Exception as error:

        print("\n")
        print("=" * 80)
        print("GOLD MASTER PIPELINE FAILED")
        print("=" * 80)

        print(f"Error: {str(error)}")

        raise

    finally:

        if pipeline_status == "FAILED":
            print("\nGold pipeline ended with FAILED status.")


# ============================================================
# STANDALONE EXECUTION
# ============================================================

if __name__ == "__main__":

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("SupplyChain360_Gold_Master_Pipeline")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        result = run_gold_transformation(spark)

        if result["overall_status"] != "SUCCESS":
            raise RuntimeError(
                "Gold master pipeline did not complete successfully."
            )

    finally:

        spark.stop()
