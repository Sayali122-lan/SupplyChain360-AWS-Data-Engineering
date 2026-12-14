
"""
SupplyChain360 AWS
Gold Layer - Fact Transformation

Creates:
1. fact_purchase_orders
2. fact_inventory
3. fact_shipments
4. fact_shipment_events

Fact grains:
- One row per purchase order
- One row per inventory record
- One row per shipment
- One row per shipment event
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

def read_silver(spark, dataset):
    return spark.read.parquet(
        f"{SILVER_BASE_PATH}/{dataset}"
    )


def read_dimension(spark, dimension):
    return spark.read.parquet(
        f"{DIMENSION_BASE_PATH}/{dimension}"
    )


def write_fact(df, table_name):

    output_path = f"{FACT_BASE_PATH}/{table_name}"

    (
        df.write
        .mode("overwrite")
        .parquet(output_path)
    )

    print(f"Written: {output_path}")

    return df


def parse_date(column_name):

    cleaned = F.when(
        F.trim(F.col(column_name)) == "",
        F.lit(None).cast("string")
    ).otherwise(F.trim(F.col(column_name)))

    return F.to_date(
        F.try_to_timestamp(cleaned)
    )


def add_date_key(df, date_dimension, source_column, output_column):

    """
    Add date surrogate key using dim_date.

    Null source dates remain null.
    """

    prepared = df.withColumn(
        "_join_date",
        parse_date(source_column)
    )

    date_lookup = date_dimension.select(
        F.col("full_date").alias("_dimension_date"),
        F.col("date_key").alias(output_column)
    )

    return (
        prepared
        .join(
            date_lookup,
            F.col("_join_date") == F.col("_dimension_date"),
            "left"
        )
        .drop("_join_date", "_dimension_date")
    )


# ============================================================
# LOAD GOLD DIMENSIONS
# ============================================================

def load_dimensions(spark):

    return {
        "supplier": read_dimension(spark, "dim_supplier"),
        "product": read_dimension(spark, "dim_product"),
        "warehouse": read_dimension(spark, "dim_warehouse"),
        "carrier": read_dimension(spark, "dim_carrier"),
        "date": read_dimension(spark, "dim_date")
    }


# ============================================================
# 1. PURCHASE ORDER FACT
# ============================================================

def build_fact_purchase_orders(spark, dimensions):

    print("\nBuilding fact_purchase_orders...")

    source = read_silver(
        spark,
        "purchase_orders"
    )

    suppliers = dimensions["supplier"].select(
        "supplier_id",
        "supplier_key"
    )

    products = dimensions["product"].select(
        "product_id",
        "product_key"
    )

    dates = dimensions["date"]

    df = (
        source
        .join(suppliers, "supplier_id", "left")
        .join(products, "product_id", "left")
    )

    df = add_date_key(
        df,
        dates,
        "order_date",
        "order_date_key"
    )

    df = add_date_key(
        df,
        dates,
        "expected_date",
        "expected_date_key"
    )

    df = (
        df
        .withColumn(
            "order_value",
            F.round(
                F.col("quantity") * F.col("unit_price"),
                2
            )
        )
        .select(
            "po_id",
            "supplier_key",
            "product_key",
            "order_date_key",
            "expected_date_key",
            "quantity",
            "unit_price",
            "order_value",
            "status",
            "last_updated",
            "source_system"
        )
    )

    return write_fact(
        df,
        "fact_purchase_orders"
    )


# ============================================================
# 2. INVENTORY FACT
# ============================================================

def build_fact_inventory(spark, dimensions):

    print("\nBuilding fact_inventory...")

    source = read_silver(
        spark,
        "inventory"
    )

    warehouses = dimensions["warehouse"].select(
        "warehouse_id",
        "warehouse_key"
    )

    products = dimensions["product"].select(
        "product_id",
        "product_key"
    )

    dates = dimensions["date"]

    df = (
        source
        .join(warehouses, "warehouse_id", "left")
        .join(products, "product_id", "left")
    )

    df = add_date_key(
        df,
        dates,
        "last_updated",
        "last_updated_date_key"
    )

    df = df.select(
        "inventory_id",
        "warehouse_key",
        "product_key",
        "last_updated_date_key",
        "available_quantity",
        "reserved_quantity",
        "stock_on_hand",
        "last_updated",
        "source_system"
    )

    return write_fact(
        df,
        "fact_inventory"
    )


# ============================================================
# 3. SHIPMENT FACT
# ============================================================

def build_fact_shipments(spark, dimensions):

    print("\nBuilding fact_shipments...")

    source = read_silver(
        spark,
        "shipments"
    )

    carriers = dimensions["carrier"].select(
        "carrier",
        "carrier_key"
    )

    dates = dimensions["date"]

    df = source.join(
        carriers,
        "carrier",
        "left"
    )

    df = add_date_key(
        df,
        dates,
        "dispatch_date",
        "dispatch_date_key"
    )

    df = add_date_key(
        df,
        dates,
        "delivery_date",
        "delivery_date_key"
    )

    dispatch_timestamp = F.try_to_timestamp(
        F.col("dispatch_date")
    )

    delivery_timestamp = F.try_to_timestamp(
        F.col("delivery_date")
    )

    df = df.withColumn(
        "delivery_duration_days",
        F.when(
            dispatch_timestamp.isNotNull() &
            delivery_timestamp.isNotNull(),
            F.datediff(
                F.to_date(delivery_timestamp),
                F.to_date(dispatch_timestamp)
            )
        ).otherwise(F.lit(None).cast("integer"))
    )

    df = df.select(
        "shipment_id",
        "po_id",
        "carrier_key",
        "origin",
        "destination",
        "shipment_status",
        "dispatch_date_key",
        "delivery_date_key",
        "dispatch_date",
        "delivery_date",
        "delivery_duration_days",
        "last_updated"
    )

    return write_fact(
        df,
        "fact_shipments"
    )


# ============================================================
# 4. SHIPMENT EVENT FACT
# ============================================================

def build_fact_shipment_events(spark, dimensions):

    print("\nBuilding fact_shipment_events...")

    source = read_silver(
        spark,
        "shipment_events"
    )

    dates = dimensions["date"]

    df = add_date_key(
        source,
        dates,
        "event_timestamp",
        "event_date_key"
    )

    df = df.withColumn(
        "event_count",
        F.lit(1).cast("integer")
    )

    df = df.select(
        "event_id",
        "shipment_id",
        "event_date_key",
        "event_type",
        "event_timestamp",
        "location",
        "source_system",
        "event_count"
    )

    return write_fact(
        df,
        "fact_shipment_events"
    )


# ============================================================
# MASTER FACT EXECUTION
# ============================================================

def build_all_facts(spark):

    print("\n" + "=" * 70)
    print("SUPPLYCHAIN360 AWS - GOLD FACT TRANSFORMATION")
    print("=" * 70)

    dimensions = load_dimensions(spark)

    facts = {}

    facts["fact_purchase_orders"] = (
        build_fact_purchase_orders(spark, dimensions)
    )

    facts["fact_inventory"] = (
        build_fact_inventory(spark, dimensions)
    )

    facts["fact_shipments"] = (
        build_fact_shipments(spark, dimensions)
    )

    facts["fact_shipment_events"] = (
        build_fact_shipment_events(spark, dimensions)
    )

    print("\n" + "=" * 70)
    print("GOLD FACT TRANSFORMATION COMPLETED")
    print("=" * 70)

    for name, df in facts.items():

        print(
            f"{name}: {df.count()} records"
        )

    print("=" * 70)

    return facts


# ============================================================
# STANDALONE EXECUTION
# ============================================================

if __name__ == "__main__":

    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("SupplyChain360_Gold_Facts")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        build_all_facts(spark)

    finally:
        spark.stop()
