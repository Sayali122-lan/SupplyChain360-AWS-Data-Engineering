
"""
SupplyChain360 AWS
Gold Layer - Data Quality Validation

Validates:
1. Fact record reconciliation
2. Business key uniqueness
3. Surrogate key completeness
4. Foreign key integrity
5. Date key integrity
6. Business measure validity
"""

from pyspark.sql import functions as F

from transformations.gold.gold_schema_definitions import (
    SILVER_BASE_PATH,
    DIMENSION_BASE_PATH,
    FACT_BASE_PATH
)


# ============================================================
# COMMON FUNCTIONS
# ============================================================

def read_parquet(spark, path):
    return spark.read.parquet(path)


def count_records(df):
    return df.count()


def check_unique_key(df, key):

    return (
        df.groupBy(key)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )


def check_null_key(df, key):

    return df.filter(
        F.col(key).isNull()
    ).count()


def check_foreign_key(
    child_df,
    child_key,
    parent_df,
    parent_key
):

    child = child_df.alias("child")
    parent = parent_df.select(
        F.col(parent_key).alias("_parent_key")
    ).dropDuplicates().alias("parent")

    return (
        child
        .filter(F.col(f"child.{child_key}").isNotNull())
        .join(
            parent,
            F.col(f"child.{child_key}") ==
            F.col("parent._parent_key"),
            "left_anti"
        )
        .count()
    )


def add_result(results, check_name, failed_records):

    status = "PASSED" if failed_records == 0 else "FAILED"

    results.append({
        "check_name": check_name,
        "failed_records": int(failed_records),
        "status": status
    })

    print(
        f"{check_name:<55} "
        f"{failed_records:>8} "
        f"{status}"
    )


# ============================================================
# MASTER GOLD DATA QUALITY VALIDATION
# ============================================================

def run_gold_data_quality(spark):

    print("\n" + "=" * 85)
    print("SUPPLYCHAIN360 AWS - GOLD DATA QUALITY VALIDATION")
    print("=" * 85)

    results = []

    # --------------------------------------------------------
    # LOAD GOLD DIMENSIONS
    # --------------------------------------------------------

    supplier = read_parquet(
        spark,
        f"{DIMENSION_BASE_PATH}/dim_supplier"
    )

    product = read_parquet(
        spark,
        f"{DIMENSION_BASE_PATH}/dim_product"
    )

    warehouse = read_parquet(
        spark,
        f"{DIMENSION_BASE_PATH}/dim_warehouse"
    )

    carrier = read_parquet(
        spark,
        f"{DIMENSION_BASE_PATH}/dim_carrier"
    )

    date = read_parquet(
        spark,
        f"{DIMENSION_BASE_PATH}/dim_date"
    )

    # --------------------------------------------------------
    # LOAD GOLD FACTS
    # --------------------------------------------------------

    purchase_orders = read_parquet(
        spark,
        f"{FACT_BASE_PATH}/fact_purchase_orders"
    )

    inventory = read_parquet(
        spark,
        f"{FACT_BASE_PATH}/fact_inventory"
    )

    shipments = read_parquet(
        spark,
        f"{FACT_BASE_PATH}/fact_shipments"
    )

    shipment_events = read_parquet(
        spark,
        f"{FACT_BASE_PATH}/fact_shipment_events"
    )

    # --------------------------------------------------------
    # LOAD SILVER SOURCE DATASETS
    # --------------------------------------------------------

    silver_sources = {
        name: read_parquet(
            spark,
            f"{SILVER_BASE_PATH}/{name}"
        )
        for name in [
            "purchase_orders",
            "inventory",
            "shipments",
            "shipment_events"
        ]
    }

    # --------------------------------------------------------
    # 1. FACT RECORD RECONCILIATION
    # --------------------------------------------------------

    print("\n1. FACT RECORD RECONCILIATION")

    fact_sources = {
        "fact_purchase_orders": (
            purchase_orders,
            silver_sources["purchase_orders"]
        ),
        "fact_inventory": (
            inventory,
            silver_sources["inventory"]
        ),
        "fact_shipments": (
            shipments,
            silver_sources["shipments"]
        ),
        "fact_shipment_events": (
            shipment_events,
            silver_sources["shipment_events"]
        )
    }

    for name, (gold_df, silver_df) in fact_sources.items():

        difference = abs(
            gold_df.count() - silver_df.count()
        )

        add_result(
            results,
            f"{name} record reconciliation",
            difference
        )

    # --------------------------------------------------------
    # 2. FACT BUSINESS KEY UNIQUENESS
    # --------------------------------------------------------

    print("\n2. FACT BUSINESS KEY UNIQUENESS")

    fact_primary_keys = [
        (purchase_orders, "po_id", "fact_purchase_orders"),
        (inventory, "inventory_id", "fact_inventory"),
        (shipments, "shipment_id", "fact_shipments"),
        (shipment_events, "event_id", "fact_shipment_events")
    ]

    for df, key, name in fact_primary_keys:

        add_result(
            results,
            f"{name} duplicate {key}",
            check_unique_key(df, key)
        )

        add_result(
            results,
            f"{name} null {key}",
            check_null_key(df, key)
        )

    # --------------------------------------------------------
    # 3. DIMENSION SURROGATE KEY VALIDATION
    # --------------------------------------------------------

    print("\n3. DIMENSION SURROGATE KEY VALIDATION")

    dimension_keys = [
        (supplier, "supplier_key", "dim_supplier"),
        (product, "product_key", "dim_product"),
        (warehouse, "warehouse_key", "dim_warehouse"),
        (carrier, "carrier_key", "dim_carrier"),
        (date, "date_key", "dim_date")
    ]

    for df, key, name in dimension_keys:

        add_result(
            results,
            f"{name} duplicate surrogate keys",
            check_unique_key(df, key)
        )

        add_result(
            results,
            f"{name} null surrogate keys",
            check_null_key(df, key)
        )

    # --------------------------------------------------------
    # 4. FACT FOREIGN KEY VALIDATION
    # --------------------------------------------------------

    print("\n4. FACT FOREIGN KEY VALIDATION")

    foreign_key_checks = [

        (
            purchase_orders,
            "supplier_key",
            supplier,
            "supplier_key",
            "PO -> Supplier"
        ),

        (
            purchase_orders,
            "product_key",
            product,
            "product_key",
            "PO -> Product"
        ),

        (
            inventory,
            "warehouse_key",
            warehouse,
            "warehouse_key",
            "Inventory -> Warehouse"
        ),

        (
            inventory,
            "product_key",
            product,
            "product_key",
            "Inventory -> Product"
        ),

        (
            shipments,
            "carrier_key",
            carrier,
            "carrier_key",
            "Shipment -> Carrier"
        ),

        (
            purchase_orders,
            "order_date_key",
            date,
            "date_key",
            "PO -> Order Date"
        ),

        (
            purchase_orders,
            "expected_date_key",
            date,
            "date_key",
            "PO -> Expected Date"
        ),

        (
            inventory,
            "last_updated_date_key",
            date,
            "date_key",
            "Inventory -> Date"
        ),

        (
            shipments,
            "dispatch_date_key",
            date,
            "date_key",
            "Shipment -> Dispatch Date"
        ),

        (
            shipments,
            "delivery_date_key",
            date,
            "date_key",
            "Shipment -> Delivery Date"
        ),

        (
            shipment_events,
            "event_date_key",
            date,
            "date_key",
            "Shipment Event -> Date"
        )

    ]

    for (
        child,
        child_key,
        parent,
        parent_key,
        label
    ) in foreign_key_checks:

        add_result(
            results,
            f"{label} unmatched keys",
            check_foreign_key(
                child,
                child_key,
                parent,
                parent_key
            )
        )

    # Shipment -> Purchase Order
    add_result(
        results,
        "Shipment -> Purchase Order unmatched keys",
        check_foreign_key(
            shipments,
            "po_id",
            silver_sources["purchase_orders"],
            "po_id"
        )
    )

    # Shipment Event -> Shipment
    add_result(
        results,
        "Shipment Event -> Shipment unmatched keys",
        check_foreign_key(
            shipment_events,
            "shipment_id",
            shipments,
            "shipment_id"
        )
    )

    # --------------------------------------------------------
    # 5. BUSINESS MEASURE VALIDATION
    # --------------------------------------------------------

    print("\n5. BUSINESS MEASURE VALIDATION")

    add_result(
        results,
        "Purchase order quantity <= 0",
        purchase_orders.filter(
            F.col("quantity").isNull() |
            (F.col("quantity") <= 0)
        ).count()
    )

    add_result(
        results,
        "Purchase order unit price <= 0",
        purchase_orders.filter(
            F.col("unit_price").isNull() |
            (F.col("unit_price") <= 0)
        ).count()
    )

    add_result(
        results,
        "Purchase order value mismatch",
        purchase_orders.filter(
            F.col("order_value").isNull() |
            (
                F.abs(
                    F.col("order_value") -
                    F.round(
                        F.col("quantity") *
                        F.col("unit_price"),
                        2
                    )
                ) > 0.001
            )
        ).count()
    )

    add_result(
        results,
        "Negative inventory quantities",
        inventory.filter(
            (F.col("available_quantity") < 0) |
            (F.col("reserved_quantity") < 0) |
            (F.col("stock_on_hand") < 0)
        ).count()
    )

    add_result(
        results,
        "Inventory quantity mismatch",
        inventory.filter(
            F.col("stock_on_hand") != (
                F.col("available_quantity") +
                F.col("reserved_quantity")
            )
        ).count()
    )

    add_result(
        results,
        "Invalid shipment delivery duration",
        shipments.filter(
            F.col("delivery_duration_days") < 0
        ).count()
    )

    add_result(
        results,
        "Invalid shipment event count",
        shipment_events.filter(
            F.col("event_count") != 1
        ).count()
    )

    # --------------------------------------------------------
    # 6. DATE DIMENSION VALIDATION
    # --------------------------------------------------------

    print("\n6. DATE DIMENSION VALIDATION")

    add_result(
        results,
        "Date dimension key mismatch",
        date.filter(
            F.col("date_key") !=
            F.date_format(
                F.col("full_date"),
                "yyyyMMdd"
            ).cast("integer")
        ).count()
    )

    # --------------------------------------------------------
    # 7. FINAL SUMMARY
    # --------------------------------------------------------

    passed = sum(
        1 for r in results
        if r["status"] == "PASSED"
    )

    failed = sum(
        1 for r in results
        if r["status"] == "FAILED"
    )

    total = len(results)

    print("\n" + "=" * 85)
    print("GOLD DATA QUALITY SUMMARY")
    print("=" * 85)

    print(f"Total checks : {total}")
    print(f"Passed       : {passed}")
    print(f"Failed       : {failed}")

    overall_status = (
        "SUCCESS" if failed == 0 else "FAILED"
    )

    print(f"Status       : {overall_status}")
    print("=" * 85)

    return {
        "total_checks": total,
        "passed_checks": passed,
        "failed_checks": failed,
        "overall_status": overall_status,
        "results": results
    }


# ============================================================
# STANDALONE EXECUTION
# ============================================================

if __name__ == "__main__":

    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("SupplyChain360_Gold_Data_Quality")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        result = run_gold_data_quality(spark)

        if result["failed_checks"] > 0:
            raise RuntimeError(
                "Gold data quality validation failed. "
                "Review the failed checks before proceeding."
            )

    finally:
        spark.stop()
