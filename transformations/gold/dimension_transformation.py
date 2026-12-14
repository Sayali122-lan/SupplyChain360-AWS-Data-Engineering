
"""
SupplyChain360 AWS
Gold Layer - Dimension Transformation

Creates five Gold dimension tables:
1. dim_supplier
2. dim_product
3. dim_warehouse
4. dim_carrier
5. dim_date

Uses deterministic surrogate keys for repeatable batch runs.
"""

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from transformations.gold.gold_schema_definitions import (
    SILVER_BASE_PATH,
    DIMENSION_BASE_PATH,
    DIMENSION_TABLES,
    DATE_DIMENSION,
    DATE_SOURCE_COLUMNS
)


# ============================================================
# COMMON FUNCTIONS
# ============================================================

def read_silver(spark, dataset_name):
    """Read a Silver Parquet dataset."""

    path = f"{SILVER_BASE_PATH}/{dataset_name}"

    return spark.read.parquet(path)


def write_dimension(df, table_name):
    """Write a dimension table as Parquet."""

    output_path = f"{DIMENSION_BASE_PATH}/{table_name}"

    (
        df.write
        .mode("overwrite")
        .parquet(output_path)
    )

    print(f"Written: {output_path}")

    return df


def add_surrogate_key(df, business_key, surrogate_key):
    """
    Generate deterministic integer surrogate keys.

    Keys are assigned by sorting the business key.
    """

    window_spec = Window.orderBy(
        F.col(business_key).asc()
    )

    return (
        df.withColumn(
            surrogate_key,
            F.row_number().over(window_spec).cast("long")
        )
    )


def parse_source_date(column_name):
    """
    Parse supported source date/timestamp values.

    Handles:
    yyyy-MM-dd
    yyyy-MM-dd HH:mm:ss
    yyyy-MM-ddTHH:mm:ss
    """

    cleaned = F.when(
        F.trim(F.col(column_name)) == "",
        F.lit(None).cast("string")
    ).otherwise(F.trim(F.col(column_name)))

    return F.to_date(
        F.try_to_timestamp(cleaned)
    )


# ============================================================
# 1. SUPPLIER DIMENSION
# ============================================================

def build_dim_supplier(spark):

    print("\nBuilding dim_supplier...")

    config = DIMENSION_TABLES["dim_supplier"]

    source_df = read_silver(
        spark,
        config["source"]
    )

    df = source_df.select(
        *config["attributes"]
    )

    df = df.dropDuplicates([
        config["business_key"]
    ])

    df = add_surrogate_key(
        df,
        config["business_key"],
        config["surrogate_key"]
    )

    df = df.select(
        config["surrogate_key"],
        *config["attributes"]
    )

    return write_dimension(
        df,
        "dim_supplier"
    )


# ============================================================
# 2. PRODUCT DIMENSION
# ============================================================

def build_dim_product(spark):

    print("\nBuilding dim_product...")

    config = DIMENSION_TABLES["dim_product"]

    source_df = read_silver(
        spark,
        config["source"]
    )

    df = source_df.select(
        *config["attributes"]
    )

    df = df.dropDuplicates([
        config["business_key"]
    ])

    df = add_surrogate_key(
        df,
        config["business_key"],
        config["surrogate_key"]
    )

    df = df.select(
        config["surrogate_key"],
        *config["attributes"]
    )

    return write_dimension(
        df,
        "dim_product"
    )


# ============================================================
# 3. WAREHOUSE DIMENSION
# ============================================================

def build_dim_warehouse(spark):

    print("\nBuilding dim_warehouse...")

    config = DIMENSION_TABLES["dim_warehouse"]

    source_df = read_silver(
        spark,
        config["source"]
    )

    df = source_df.select(
        *config["attributes"]
    )

    df = df.dropDuplicates([
        config["business_key"]
    ])

    df = add_surrogate_key(
        df,
        config["business_key"],
        config["surrogate_key"]
    )

    df = df.select(
        config["surrogate_key"],
        *config["attributes"]
    )

    return write_dimension(
        df,
        "dim_warehouse"
    )


# ============================================================
# 4. CARRIER DIMENSION
# ============================================================

def build_dim_carrier(spark):

    print("\nBuilding dim_carrier...")

    config = DIMENSION_TABLES["dim_carrier"]

    source_df = read_silver(
        spark,
        config["source"]
    )

    df = (
        source_df
        .select(
            F.trim(F.col("carrier")).alias("carrier")
        )
        .filter(
            F.col("carrier").isNotNull() &
            (F.col("carrier") != "")
        )
        .dropDuplicates(["carrier"])
    )

    df = add_surrogate_key(
        df,
        config["business_key"],
        config["surrogate_key"]
    )

    df = df.select(
        config["surrogate_key"],
        *config["attributes"]
    )

    return write_dimension(
        df,
        "dim_carrier"
    )


# ============================================================
# 5. DATE DIMENSION
# ============================================================

def build_dim_date(spark):

    print("\nBuilding dim_date...")

    date_frames = []

    # Collect valid dates from all configured Silver columns.
    for dataset_name, columns in DATE_SOURCE_COLUMNS.items():

        source_df = read_silver(
            spark,
            dataset_name
        )

        for column_name in columns:

            date_df = (
                source_df
                .select(
                    parse_source_date(column_name).alias(
                        "full_date"
                    )
                )
                .filter(
                    F.col("full_date").isNotNull()
                )
            )

            date_frames.append(date_df)

    if not date_frames:
        raise ValueError(
            "No date source columns configured."
        )

    combined_dates = date_frames[0]

    for date_df in date_frames[1:]:
        combined_dates = combined_dates.unionByName(
            date_df
        )

    bounds = combined_dates.agg(
        F.min("full_date").alias("min_date"),
        F.max("full_date").alias("max_date")
    ).first()

    min_date = bounds["min_date"]
    max_date = bounds["max_date"]

    if min_date is None or max_date is None:
        raise ValueError(
            "No valid dates found in Silver datasets."
        )

    # Generate a continuous calendar between the
    # earliest and latest observed dates.
    calendar_df = spark.sql(
        f"""
        SELECT explode(
            sequence(
                DATE '{min_date.isoformat()}',
                DATE '{max_date.isoformat()}',
                INTERVAL 1 DAY
            )
        ) AS full_date
        """
    )

    # Build calendar attributes.
    df = (
        calendar_df
        .withColumn(
            "date_key",
            F.date_format(
                F.col("full_date"),
                "yyyyMMdd"
            ).cast("integer")
        )
        .withColumn(
            "day",
            F.dayofmonth("full_date")
        )
        .withColumn(
            "day_name",
            F.date_format("full_date", "EEEE")
        )
        .withColumn(
            "day_of_week",
            F.dayofweek("full_date")
        )
        .withColumn(
            "week_of_year",
            F.weekofyear("full_date")
        )
        .withColumn(
            "month",
            F.month("full_date")
        )
        .withColumn(
            "month_name",
            F.date_format("full_date", "MMMM")
        )
        .withColumn(
            "quarter",
            F.quarter("full_date")
        )
        .withColumn(
            "year",
            F.year("full_date")
        )
        .withColumn(
            "is_weekend",
            F.dayofweek("full_date").isin([1, 7])
        )
    )

    df = df.select(
        "date_key",
        *DATE_DIMENSION["attributes"]
    )

    return write_dimension(
        df,
        "dim_date"
    )


# ============================================================
# MASTER DIMENSION EXECUTION
# ============================================================

def build_all_dimensions(spark):

    print("\n" + "=" * 70)
    print("SUPPLYCHAIN360 AWS - GOLD DIMENSION TRANSFORMATION")
    print("=" * 70)

    dimensions = {}

    dimensions["dim_supplier"] = build_dim_supplier(spark)

    dimensions["dim_product"] = build_dim_product(spark)

    dimensions["dim_warehouse"] = build_dim_warehouse(spark)

    dimensions["dim_carrier"] = build_dim_carrier(spark)

    dimensions["dim_date"] = build_dim_date(spark)

    print("\n" + "=" * 70)
    print("GOLD DIMENSION TRANSFORMATION COMPLETED")
    print("=" * 70)

    for name, df in dimensions.items():

        print(
            f"{name}: {df.count()} records"
        )

    print("=" * 70)

    return dimensions


# ============================================================
# STANDALONE EXECUTION
# ============================================================

if __name__ == "__main__":

    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("SupplyChain360_Gold_Dimensions")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        build_all_dimensions(spark)

    finally:
        spark.stop()
