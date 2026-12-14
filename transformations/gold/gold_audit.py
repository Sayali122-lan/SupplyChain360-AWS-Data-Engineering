
"""
SupplyChain360 AWS
Gold Layer - Audit and Reconciliation

Responsibilities:
1. Read Gold dimension and fact tables.
2. Capture record counts.
3. Compare fact counts against Silver sources.
4. Execute Gold data quality validation.
5. Generate a structured JSON audit report.
6. Record overall execution status.
"""

import json
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession

from transformations.gold.gold_schema_definitions import (
    SILVER_BASE_PATH,
    DIMENSION_BASE_PATH,
    FACT_BASE_PATH
)

from transformations.gold.gold_data_quality import (
    run_gold_data_quality
)


# ============================================================
# PROJECT CONFIGURATION
# ============================================================

PROJECT_NAME = "SupplyChain360 AWS"
LAYER_NAME = "GOLD"

DIMENSION_TABLES = [
    "dim_supplier",
    "dim_product",
    "dim_warehouse",
    "dim_carrier",
    "dim_date"
]

FACT_TABLES = [
    "fact_purchase_orders",
    "fact_inventory",
    "fact_shipments",
    "fact_shipment_events"
]

FACT_SOURCE_MAPPING = {
    "fact_purchase_orders": "purchase_orders",
    "fact_inventory": "inventory",
    "fact_shipments": "shipments",
    "fact_shipment_events": "shipment_events"
}

AUDIT_DIRECTORY = Path("monitoring/gold_audit")

AUDIT_FILE = (
    AUDIT_DIRECTORY /
    "gold_transformation_audit.json"
)


# ============================================================
# SPARK DATA ACCESS
# ============================================================

def read_table(spark, base_path, table_name):

    path = f"{base_path}/{table_name}"

    return spark.read.parquet(path)


def get_table_count(spark, base_path, table_name):

    df = read_table(
        spark,
        base_path,
        table_name
    )

    return df.count()


# ============================================================
# DIMENSION AUDIT
# ============================================================

def audit_dimensions(spark):

    print("\n" + "=" * 70)
    print("GOLD DIMENSION AUDIT")
    print("=" * 70)

    audit_results = {}

    for table_name in DIMENSION_TABLES:

        count = get_table_count(
            spark,
            DIMENSION_BASE_PATH,
            table_name
        )

        audit_results[table_name] = {
            "record_count": count,
            "status": "SUCCESS"
        }

        print(
            f"{table_name:<30} {count:>10} records"
        )

    return audit_results


# ============================================================
# FACT AUDIT AND SOURCE RECONCILIATION
# ============================================================

def audit_facts(spark):

    print("\n" + "=" * 70)
    print("GOLD FACT AUDIT")
    print("=" * 70)

    audit_results = {}

    for fact_name, source_name in FACT_SOURCE_MAPPING.items():

        gold_df = read_table(
            spark,
            FACT_BASE_PATH,
            fact_name
        )

        silver_df = read_table(
            spark,
            SILVER_BASE_PATH,
            source_name
        )

        gold_count = gold_df.count()
        silver_count = silver_df.count()

        reconciled = gold_count == silver_count

        audit_results[fact_name] = {
            "silver_source": source_name,
            "silver_record_count": silver_count,
            "gold_record_count": gold_count,
            "reconciliation_status": (
                "PASSED" if reconciled else "FAILED"
            ),
            "status": (
                "SUCCESS" if reconciled else "FAILED"
            )
        }

        print(
            f"{fact_name:<30} "
            f"Silver: {silver_count:>8} | "
            f"Gold: {gold_count:>8} | "
            f"{'PASSED' if reconciled else 'FAILED'}"
        )

    return audit_results


# ============================================================
# GOLD DATA QUALITY AUDIT
# ============================================================

def audit_data_quality(spark):

    print("\n" + "=" * 70)
    print("GOLD DATA QUALITY AUDIT")
    print("=" * 70)

    quality_result = run_gold_data_quality(spark)

    return quality_result


# ============================================================
# OVERALL STATUS
# ============================================================

def determine_overall_status(
    dimension_results,
    fact_results,
    quality_results
):

    dimension_failed = any(
        result["status"] != "SUCCESS"
        for result in dimension_results.values()
    )

    fact_failed = any(
        result["status"] != "SUCCESS"
        for result in fact_results.values()
    )

    quality_failed = (
        quality_results["failed_checks"] > 0
        or quality_results["overall_status"] != "SUCCESS"
    )

    return (
        "FAILED"
        if dimension_failed or fact_failed or quality_failed
        else "SUCCESS"
    )


# ============================================================
# JSON AUDIT REPORT
# ============================================================

def write_audit_report(audit_report):

    AUDIT_DIRECTORY.mkdir(
        parents=True,
        exist_ok=True
    )

    with open(
        AUDIT_FILE,
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(
            audit_report,
            file,
            indent=4,
            default=str
        )

    print("\nAudit report saved:")
    print(AUDIT_FILE.resolve())


# ============================================================
# MASTER GOLD AUDIT
# ============================================================

def run_gold_audit(spark):

    execution_timestamp = datetime.now(
        timezone.utc
    ).isoformat()

    print("\n" + "=" * 75)
    print("SUPPLYCHAIN360 AWS - GOLD LAYER AUDIT")
    print("=" * 75)

    dimension_results = audit_dimensions(spark)

    fact_results = audit_facts(spark)

    quality_results = audit_data_quality(spark)

    total_dimension_records = sum(
        item["record_count"]
        for item in dimension_results.values()
    )

    total_fact_records = sum(
        item["gold_record_count"]
        for item in fact_results.values()
    )

    total_silver_fact_records = sum(
        item["silver_record_count"]
        for item in fact_results.values()
    )

    overall_status = determine_overall_status(
        dimension_results,
        fact_results,
        quality_results
    )

    audit_report = {
        "project": PROJECT_NAME,
        "layer": LAYER_NAME,
        "execution_timestamp": execution_timestamp,

        "dimension_summary": {
            "total_dimensions": len(dimension_results),
            "total_records": total_dimension_records,
            "tables": dimension_results
        },

        "fact_summary": {
            "total_fact_tables": len(fact_results),
            "total_gold_records": total_fact_records,
            "total_silver_source_records": (
                total_silver_fact_records
            ),
            "record_reconciliation": (
                total_fact_records ==
                total_silver_fact_records
            ),
            "tables": fact_results
        },

        "data_quality_summary": quality_results,

        "overall_status": overall_status
    }

    write_audit_report(audit_report)

    print("\n" + "=" * 75)
    print("GOLD AUDIT SUMMARY")
    print("=" * 75)

    print(
        f"Dimension tables       : {len(dimension_results)}"
    )

    print(
        f"Dimension records      : {total_dimension_records}"
    )

    print(
        f"Fact tables            : {len(fact_results)}"
    )

    print(
        f"Gold fact records      : {total_fact_records}"
    )

    print(
        f"Silver source records  : {total_silver_fact_records}"
    )

    print(
        f"Quality checks passed  : "
        f"{quality_results['passed_checks']}"
    )

    print(
        f"Quality checks failed  : "
        f"{quality_results['failed_checks']}"
    )

    print(
        f"Overall status         : {overall_status}"
    )

    print("=" * 75)

    return audit_report


# ============================================================
# STANDALONE EXECUTION
# ============================================================

if __name__ == "__main__":

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("SupplyChain360_Gold_Audit")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        report = run_gold_audit(spark)

        if report["overall_status"] != "SUCCESS":

            raise RuntimeError(
                "Gold audit failed. Review the JSON audit report."
            )

    finally:

        spark.stop()
