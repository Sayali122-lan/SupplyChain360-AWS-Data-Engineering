
"""
SupplyChain360 AWS - End-to-End Integration Tests

Validates:
1. Source-to-Silver record reconciliation.
2. Silver-to-Gold fact reconciliation.
3. Gold dimension surrogate-key uniqueness.
4. Gold fact-to-dimension referential integrity.
5. Master pipeline audit completeness.

Run from project root:
python -m unittest discover -s tests/integration -v
"""

import csv
import json
import unittest
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


ROOT = Path(__file__).resolve().parents[2]

DATASETS = {
    "suppliers": ("datasets/suppliers/suppliers.csv", "csv"),
    "products": ("datasets/products/products.csv", "csv"),
    "warehouses": ("datasets/warehouses/warehouses.csv", "csv"),
    "purchase_orders": (
        "datasets/purchase_orders/purchase_orders.csv", "csv"
    ),
    "inventory": ("datasets/inventory/inventory.csv", "csv"),
    "shipments": ("datasets/shipments/shipments.json", "json"),
    "shipment_events": (
        "datasets/shipment_events/shipment_events.json", "json"
    ),
}

FACTS = {
    "fact_purchase_orders": "purchase_orders",
    "fact_inventory": "inventory",
    "fact_shipments": "shipments",
    "fact_shipment_events": "shipment_events",
}

DIMENSIONS = [
    "dim_supplier",
    "dim_product",
    "dim_warehouse",
    "dim_carrier",
    "dim_date",
]


def source_record_count(relative_path, file_type):
    """Return source record count without changing source files."""

    path = ROOT / relative_path

    if file_type == "csv":
        with path.open(encoding="utf-8", newline="") as file:
            return sum(1 for _ in csv.DictReader(file))

    if file_type == "json":
        with path.open(encoding="utf-8") as file:
            return len(json.load(file))

    raise ValueError(f"Unsupported source type: {file_type}")


def read_audit():
    """Load the latest master pipeline audit."""

    path = ROOT / "monitoring/pipeline_audit/master_pipeline_audit.json"

    with path.open(encoding="utf-8") as file:
        return json.load(file)


class SupplyChain360IntegrationTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("SupplyChain360IntegrationTests")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )

        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    @classmethod
    def read_parquet(cls, relative_path):
        path = ROOT / relative_path

        if not path.exists():
            raise FileNotFoundError(
                f"Expected Parquet output does not exist: {path}"
            )

        return cls.spark.read.parquet(str(path))

    # ---------------------------------------------------------
    # TEST 1: SOURCE TO SILVER RECONCILIATION
    # ---------------------------------------------------------

    def test_source_to_silver_reconciliation(self):
        for dataset, (source_path, file_type) in DATASETS.items():

            with self.subTest(dataset=dataset):

                source_count = source_record_count(
                    source_path, file_type
                )

                silver = self.read_parquet(
                    f"data_lake/silver/{dataset}"
                )

                quarantine = self.read_parquet(
                    f"data_lake/quarantine/{dataset}"
                )

                silver_count = silver.count()
                quarantine_count = quarantine.count()

                self.assertEqual(
                    source_count,
                    silver_count + quarantine_count,
                    (
                        f"{dataset}: source={source_count}, "
                        f"silver={silver_count}, "
                        f"quarantine={quarantine_count}"
                    )
                )

    # ---------------------------------------------------------
    # TEST 2: SILVER TO GOLD FACT RECONCILIATION
    # ---------------------------------------------------------

    def test_silver_to_gold_fact_reconciliation(self):
        for fact_table, silver_dataset in FACTS.items():

            with self.subTest(fact=fact_table):

                silver = self.read_parquet(
                    f"data_lake/silver/{silver_dataset}"
                )

                gold = self.read_parquet(
                    f"data_lake/gold/facts/{fact_table}"
                )

                self.assertEqual(
                    silver.count(),
                    gold.count(),
                    f"Record mismatch in {fact_table}"
                )

    # ---------------------------------------------------------
    # TEST 3: GOLD DIMENSION SURROGATE KEY VALIDATION
    # ---------------------------------------------------------

    def test_dimension_surrogate_keys(self):

        for dimension in DIMENSIONS:

            with self.subTest(dimension=dimension):

                df = self.read_parquet(
                    f"data_lake/gold/dimensions/{dimension}"
                )

                key_column = dimension.replace("dim_", "") + "_key"

                self.assertIn(
                    key_column,
                    df.columns,
                    f"{dimension} missing {key_column}"
                )

                self.assertEqual(
                    0,
                    df.filter(
                        F.col(key_column).isNull()
                    ).count(),
                    f"{dimension} contains null surrogate keys"
                )

                self.assertEqual(
                    0,
                    df.groupBy(key_column)
                    .count()
                    .filter(F.col("count") > 1)
                    .count(),
                    f"{dimension} contains duplicate surrogate keys"
                )

    # ---------------------------------------------------------
    # TEST 4: FACT TO DIMENSION REFERENTIAL INTEGRITY
    # ---------------------------------------------------------

    def assert_foreign_key_valid(
        self, fact, fact_column, dimension, dimension_column
    ):
        """
        Verify that every non-null fact foreign key
        exists in the corresponding dimension.
        """

        fact_keys = (
            fact.select(F.col(fact_column).alias("fk"))
            .filter(F.col("fk").isNotNull())
        )

        dimension_keys = (
            dimension.select(
                F.col(dimension_column).alias("dk")
            )
            .filter(F.col("dk").isNotNull())
            .distinct()
        )

        unmatched = fact_keys.join(
            dimension_keys,
            fact_keys.fk == dimension_keys.dk,
            "left_anti"
        )

        self.assertEqual(
            0,
            unmatched.count(),
            (
                f"Invalid foreign key: "
                f"{fact_column} -> {dimension_column}"
            )
        )

    def test_fact_dimension_referential_integrity(self):

        dim_supplier = self.read_parquet(
            "data_lake/gold/dimensions/dim_supplier"
        )
        dim_product = self.read_parquet(
            "data_lake/gold/dimensions/dim_product"
        )
        dim_warehouse = self.read_parquet(
            "data_lake/gold/dimensions/dim_warehouse"
        )
        dim_carrier = self.read_parquet(
            "data_lake/gold/dimensions/dim_carrier"
        )
        dim_date = self.read_parquet(
            "data_lake/gold/dimensions/dim_date"
        )

        fact_po = self.read_parquet(
            "data_lake/gold/facts/fact_purchase_orders"
        )
        fact_inventory = self.read_parquet(
            "data_lake/gold/facts/fact_inventory"
        )
        fact_shipments = self.read_parquet(
            "data_lake/gold/facts/fact_shipments"
        )
        fact_events = self.read_parquet(
            "data_lake/gold/facts/fact_shipment_events"
        )

        checks = [
            (fact_po, "supplier_key", dim_supplier, "supplier_key"),
            (fact_po, "product_key", dim_product, "product_key"),
            (fact_po, "order_date_key", dim_date, "date_key"),
            (fact_po, "expected_date_key", dim_date, "date_key"),

            (fact_inventory, "warehouse_key", dim_warehouse,
             "warehouse_key"),
            (fact_inventory, "product_key", dim_product, "product_key"),
            (fact_inventory, "last_updated_date_key", dim_date,
             "date_key"),

            (fact_shipments, "carrier_key", dim_carrier, "carrier_key"),
            (fact_shipments, "dispatch_date_key", dim_date, "date_key"),
            (fact_shipments, "delivery_date_key", dim_date, "date_key"),

            (fact_events, "event_date_key", dim_date, "date_key"),
        ]

        for fact, fact_column, dimension, dimension_column in checks:

            with self.subTest(
                fact_column=fact_column,
                dimension_column=dimension_column
            ):
                self.assert_foreign_key_valid(
                    fact,
                    fact_column,
                    dimension,
                    dimension_column
                )

    # ---------------------------------------------------------
    # TEST 5: FACT-TO-FACT BUSINESS RELATIONSHIPS
    # ---------------------------------------------------------

    def test_shipment_purchase_order_relationship(self):

        shipments = self.read_parquet(
            "data_lake/gold/facts/fact_shipments"
        )

        purchase_orders = self.read_parquet(
            "data_lake/gold/facts/fact_purchase_orders"
        )

        unmatched = (
            shipments.select("po_id")
            .filter(F.col("po_id").isNotNull())
            .distinct()
            .join(
                purchase_orders.select("po_id").distinct(),
                on="po_id",
                how="left_anti"
            )
        )

        self.assertEqual(
            0,
            unmatched.count(),
            "Shipments contain purchase orders missing from Gold"
        )

    def test_shipment_event_relationship(self):

        events = self.read_parquet(
            "data_lake/gold/facts/fact_shipment_events"
        )

        shipments = self.read_parquet(
            "data_lake/gold/facts/fact_shipments"
        )

        unmatched = (
            events.select("shipment_id")
            .filter(F.col("shipment_id").isNotNull())
            .distinct()
            .join(
                shipments.select("shipment_id").distinct(),
                on="shipment_id",
                how="left_anti"
            )
        )

        self.assertEqual(
            0,
            unmatched.count(),
            "Shipment events reference missing Gold shipments"
        )

    # ---------------------------------------------------------
    # TEST 6: MASTER PIPELINE AUDIT VALIDATION
    # ---------------------------------------------------------

    def test_master_pipeline_audit(self):

        audit = read_audit()

        self.assertEqual(
            "SUPPLYCHAIN360_MASTER_PIPELINE",
            audit.get("pipeline")
        )

        self.assertEqual(
            "SUCCESS",
            audit.get("overall_status")
        )

        self.assertEqual(
            3,
            audit.get("total_stages")
        )

        self.assertEqual(
            3,
            audit.get("successful_stages")
        )

        self.assertEqual(
            0,
            audit.get("failed_stages")
        )

        expected_stages = {
            "BRONZE_INGESTION",
            "SILVER_TRANSFORMATION",
            "GOLD_TRANSFORMATION",
        }

        actual_stages = {
            stage.get("stage_name")
            for stage in audit.get("stages", [])
        }

        self.assertEqual(expected_stages, actual_stages)

        for stage in audit.get("stages", []):

            with self.subTest(stage=stage.get("stage_name")):

                self.assertEqual("SUCCESS", stage.get("status"))
                self.assertEqual(0, stage.get("return_code"))
                self.assertIsNone(stage.get("error_message"))

                log_path = ROOT / stage["log_file"]

                self.assertTrue(
                    log_path.exists(),
                    f"Pipeline log missing: {log_path}"
                )


if __name__ == "__main__":
    unittest.main(verbosity=2)
