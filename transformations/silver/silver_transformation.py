
import sys
import json

from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# ============================================================
# 1. PROJECT ROOT AND PYTHON IMPORT PATH
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


from transformations.silver.schema_definitions import (
    SUPPLIERS_SCHEMA,
    PRODUCTS_SCHEMA,
    WAREHOUSES_SCHEMA,
    PURCHASE_ORDERS_SCHEMA,
    INVENTORY_SCHEMA,
    SHIPMENTS_SCHEMA,
    SHIPMENT_EVENTS_SCHEMA
)

from transformations.silver.data_quality_rules import (
    apply_quality_rules
)


# ============================================================
# 2. PROJECT PATH CONFIGURATION
# ============================================================

BRONZE_PATH = PROJECT_ROOT / "data_lake" / "bronze"

SILVER_PATH = PROJECT_ROOT / "data_lake" / "silver"

QUARANTINE_PATH = PROJECT_ROOT / "data_lake" / "quarantine"

AUDIT_PATH = (
    PROJECT_ROOT
    / "monitoring"
    / "silver_audit"
    / "silver_transformation_audit.json"
)


# ============================================================
# 3. DATASET CONFIGURATION
# ============================================================

DATASETS = {

    "suppliers": {
        "file": "suppliers.csv",
        "format": "csv",
        "schema": SUPPLIERS_SCHEMA,
        "primary_key": "supplier_id"
    },

    "products": {
        "file": "products.csv",
        "format": "csv",
        "schema": PRODUCTS_SCHEMA,
        "primary_key": "product_id"
    },

    "warehouses": {
        "file": "warehouses.csv",
        "format": "csv",
        "schema": WAREHOUSES_SCHEMA,
        "primary_key": "warehouse_id"
    },

    "purchase_orders": {
        "file": "purchase_orders.csv",
        "format": "csv",
        "schema": PURCHASE_ORDERS_SCHEMA,
        "primary_key": "po_id"
    },

    "inventory": {
        "file": "inventory.csv",
        "format": "csv",
        "schema": INVENTORY_SCHEMA,
        "primary_key": "inventory_id"
    },

    "shipments": {
        "file": "shipments.json",
        "format": "json",
        "schema": SHIPMENTS_SCHEMA,
        "primary_key": "shipment_id"
    },

    "shipment_events": {
        "file": "shipment_events.json",
        "format": "json",
        "schema": SHIPMENT_EVENTS_SCHEMA,
        "primary_key": "event_id"
    }

}


# ============================================================
# 4. INITIALIZE SPARK
# ============================================================

spark = (
    SparkSession.builder
    .appName("SupplyChain360_Silver_Transformation")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

audit_records = []


# ============================================================
# 5. FIND LATEST BRONZE BATCH
# ============================================================

def find_latest_source(dataset_name, filename):

    dataset_path = BRONZE_PATH / dataset_name

    candidates = list(
        dataset_path.glob(
            "ingestion_date=*/batch_id=*/" + filename
        )
    )

    if not candidates:

        raise FileNotFoundError(
            f"Bronze source not found: "
            f"{dataset_name}/{filename}"
        )

    latest_file = max(
        candidates,
        key=lambda path: path.stat().st_mtime
    )

    return latest_file


# ============================================================
# 6. READ BRONZE DATA
# ============================================================

def read_bronze(dataset_name, config):

    source_file = find_latest_source(
        dataset_name,
        config["file"]
    )

    source_path = source_file.as_posix()

    if config["format"] == "csv":

        df = (
            spark.read
            .format("csv")
            .option("header", "true")
            .option("mode", "PERMISSIVE")
            .schema(config["schema"])
            .load(source_path)
        )

    elif config["format"] == "json":

        df = (
            spark.read
            .format("json")
            .option("multiLine", "true")
            .option("mode", "PERMISSIVE")
            .schema(config["schema"])
            .load(source_path)
        )

    else:

        raise ValueError(
            f"Unsupported format: {config['format']}"
        )

    return df, source_file


# ============================================================
# 7. DATA STANDARDIZATION
# ============================================================

def standardize_data(df):

    for field in df.schema.fields:

        if field.dataType.simpleString() == "string":

            df = df.withColumn(
                field.name,
                F.trim(F.col(field.name))
            )

    return df


# ============================================================
# 8. PROCESS EACH DATASET
# ============================================================

def process_dataset(dataset_name, config):

    print("\n" + "=" * 60)

    print(
        f"PROCESSING DATASET: "
        f"{dataset_name.upper()}"
    )

    print("=" * 60)

    # --------------------------------------------------------
    # READ BRONZE
    # --------------------------------------------------------

    df, source_file = read_bronze(
        dataset_name,
        config
    )

    bronze_count = df.count()

    print(
        f"Bronze records       : {bronze_count}"
    )

    # --------------------------------------------------------
    # STANDARDIZATION
    # --------------------------------------------------------

    df = standardize_data(df)

    # --------------------------------------------------------
    # ADD SILVER METADATA
    # --------------------------------------------------------

    df = (
        df
        .withColumn(
            "_silver_processed_at",
            F.current_timestamp()
        )
        .withColumn(
            "_source_dataset",
            F.lit(dataset_name)
        )
    )

    # --------------------------------------------------------
    # APPLY DATA QUALITY RULES
    # --------------------------------------------------------

    primary_key = config["primary_key"]

    valid_df, quarantine_df = apply_quality_rules(
        df,
        dataset_name,
        primary_key
    )

    invalid_count = quarantine_df.count()

    print(
        f"Invalid records      : {invalid_count}"
    )

    # --------------------------------------------------------
    # DUPLICATE REMOVAL
    # --------------------------------------------------------

    valid_before_dedup = valid_df.count()

    valid_df = valid_df.dropDuplicates(
        [primary_key]
    )

    silver_count = valid_df.count()

    duplicate_count = (
        valid_before_dedup - silver_count
    )

    print(
        f"Duplicates removed   : {duplicate_count}"
    )

    # --------------------------------------------------------
    # WRITE SILVER PARQUET
    # --------------------------------------------------------

    silver_output = SILVER_PATH / dataset_name

    silver_output.mkdir(
        parents=True,
        exist_ok=True
    )

    (
        valid_df.write
        .mode("overwrite")
        .parquet(silver_output.as_posix())
    )

    # --------------------------------------------------------
    # WRITE QUARANTINE PARQUET
    # --------------------------------------------------------

    quarantine_output = (
        QUARANTINE_PATH / dataset_name
    )

    quarantine_output.mkdir(
        parents=True,
        exist_ok=True
    )

    (
        quarantine_df.write
        .mode("overwrite")
        .parquet(quarantine_output.as_posix())
    )

    # --------------------------------------------------------
    # RECORD RECONCILIATION
    # --------------------------------------------------------

    reconciled_count = (
        silver_count
        + invalid_count
        + duplicate_count
    )

    reconciliation_status = (
        "PASSED"
        if reconciled_count == bronze_count
        else "FAILED"
    )

    dataset_status = (
        "SUCCESS"
        if reconciliation_status == "PASSED"
        else "FAILED"
    )

    # --------------------------------------------------------
    # DATASET AUDIT
    # --------------------------------------------------------

    result = {

        "dataset": dataset_name,

        "source_file": str(
            source_file.relative_to(PROJECT_ROOT)
        ),

        "bronze_records": bronze_count,

        "silver_records": silver_count,

        "quarantined_records": invalid_count,

        "duplicate_records_removed": duplicate_count,

        "reconciled_records": reconciled_count,

        "reconciliation_status": reconciliation_status,

        "status": dataset_status

    }

    print(
        f"Silver records       : {silver_count}"
    )

    print(
        f"Quarantined records  : {invalid_count}"
    )

    print(
        f"Reconciliation       : {reconciliation_status}"
    )

    print(
        f"Dataset status       : {dataset_status}"
    )

    return result


# ============================================================
# 9. MAIN EXECUTION
# ============================================================

try:

    print("\n" + "=" * 65)

    print(
        "SUPPLYCHAIN360 AWS - SILVER TRANSFORMATION"
    )

    print("=" * 65)

    for dataset_name, config in DATASETS.items():

        result = process_dataset(
            dataset_name,
            config
        )

        audit_records.append(result)

        if result["reconciliation_status"] != "PASSED":

            raise RuntimeError(
                f"Record reconciliation failed: "
                f"{dataset_name}"
            )

    # ========================================================
    # 10. GENERATE SILVER AUDIT
    # ========================================================

    total_bronze = sum(
        record["bronze_records"]
        for record in audit_records
    )

    total_silver = sum(
        record["silver_records"]
        for record in audit_records
    )

    total_quarantined = sum(
        record["quarantined_records"]
        for record in audit_records
    )

    total_duplicates = sum(
        record["duplicate_records_removed"]
        for record in audit_records
    )

    reconciliation = (
        total_silver
        + total_quarantined
        + total_duplicates
        == total_bronze
    )

    overall_status = (
        "SUCCESS"
        if reconciliation
        else "FAILED"
    )

    audit_summary = {

        "project": "SupplyChain360 AWS",

        "layer": "SILVER",

        "execution_timestamp": datetime.now(
            timezone.utc
        ).isoformat(),

        "total_datasets": len(audit_records),

        "total_bronze_records": total_bronze,

        "total_silver_records": total_silver,

        "total_quarantined_records": total_quarantined,

        "total_duplicates_removed": total_duplicates,

        "record_reconciliation": reconciliation,

        "datasets": audit_records,

        "overall_status": overall_status

    }

    # --------------------------------------------------------
    # CREATE AUDIT DIRECTORY
    # --------------------------------------------------------

    AUDIT_PATH.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    # --------------------------------------------------------
    # WRITE AUDIT JSON
    # --------------------------------------------------------

    with open(
        AUDIT_PATH,
        "w",
        encoding="utf-8"
    ) as audit_file:

        json.dump(
            audit_summary,
            audit_file,
            indent=4
        )

    # ========================================================
    # 11. FINAL EXECUTION SUMMARY
    # ========================================================

    print("\n" + "=" * 65)

    print(
        "SILVER TRANSFORMATION COMPLETED SUCCESSFULLY"
    )

    print("=" * 65)

    print(
        f"Total datasets       : {len(audit_records)}"
    )

    print(
        f"Total Bronze records : {total_bronze}"
    )

    print(
        f"Total Silver records : {total_silver}"
    )

    print(
        f"Quarantined records  : {total_quarantined}"
    )

    print(
        f"Duplicates removed   : {total_duplicates}"
    )

    print("\nRecord reconciliation:")

    print(
        f"{total_silver} + "
        f"{total_quarantined} + "
        f"{total_duplicates} = "
        f"{total_bronze}"
    )

    print("\nAudit file:")

    print(AUDIT_PATH)

    print(
        f"\nOverall status: {overall_status}"
    )

    print("=" * 65)

    print("\nSILVER AUDIT DETAILS:")

    print(
        json.dumps(
            audit_summary,
            indent=4
        )
    )

except Exception as error:

    print("\n" + "=" * 65)

    print("SILVER TRANSFORMATION FAILED")

    print("=" * 65)

    print(f"Error: {error}")

    raise

finally:

    spark.stop()

    print("\nSpark session stopped.")
