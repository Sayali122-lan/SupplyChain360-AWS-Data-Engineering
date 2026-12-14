
"""
SupplyChain360 AWS
Gold Layer - Schema Definitions

Defines Gold dimension and fact table metadata,
business keys, surrogate keys, and source relationships.
"""

# ============================================================
# PROJECT CONFIGURATION
# ============================================================

PROJECT_NAME = "SupplyChain360 AWS"

SILVER_BASE_PATH = "data_lake/silver"
GOLD_BASE_PATH = "data_lake/gold"

DIMENSION_BASE_PATH = f"{GOLD_BASE_PATH}/dimensions"
FACT_BASE_PATH = f"{GOLD_BASE_PATH}/facts"

GOLD_AUDIT_PATH = "monitoring/gold_audit"


# ============================================================
# DIMENSION TABLE DEFINITIONS
# ============================================================

DIMENSION_TABLES = {

    "dim_supplier": {
        "source": "suppliers",
        "business_key": "supplier_id",
        "surrogate_key": "supplier_key",
        "attributes": [
            "supplier_id",
            "supplier_name",
            "country",
            "supplier_rating",
            "registration_date",
            "source_system"
        ]
    },

    "dim_product": {
        "source": "products",
        "business_key": "product_id",
        "surrogate_key": "product_key",
        "attributes": [
            "product_id",
            "product_name",
            "category",
            "unit_cost",
            "reorder_level",
            "source_system"
        ]
    },

    "dim_warehouse": {
        "source": "warehouses",
        "business_key": "warehouse_id",
        "surrogate_key": "warehouse_key",
        "attributes": [
            "warehouse_id",
            "warehouse_name",
            "city",
            "country",
            "capacity",
            "source_system"
        ]
    },

    "dim_carrier": {
        "source": "shipments",
        "business_key": "carrier",
        "surrogate_key": "carrier_key",
        "attributes": [
            "carrier"
        ]
    }
}


# ============================================================
# DATE DIMENSION CONFIGURATION
# ============================================================

DATE_DIMENSION = {
    "table_name": "dim_date",
    "surrogate_key": "date_key",
    "business_key": "full_date",
    "date_format": "yyyyMMdd",
    "attributes": [
        "full_date",
        "day",
        "day_name",
        "day_of_week",
        "week_of_year",
        "month",
        "month_name",
        "quarter",
        "year",
        "is_weekend"
    ]
}


# ============================================================
# FACT TABLE DEFINITIONS
# ============================================================

FACT_TABLES = {

    "fact_purchase_orders": {
        "source": "purchase_orders",
        "grain": "One row per purchase order",
        "business_key": "po_id",
        "foreign_keys": [
            "supplier_key",
            "product_key",
            "order_date_key",
            "expected_date_key"
        ],
        "measures": [
            "quantity",
            "unit_price",
            "order_value"
        ]
    },

    "fact_inventory": {
        "source": "inventory",
        "grain": "One row per inventory record",
        "business_key": "inventory_id",
        "foreign_keys": [
            "warehouse_key",
            "product_key",
            "last_updated_date_key"
        ],
        "measures": [
            "available_quantity",
            "reserved_quantity",
            "stock_on_hand"
        ]
    },

    "fact_shipments": {
        "source": "shipments",
        "grain": "One row per shipment",
        "business_key": "shipment_id",
        "foreign_keys": [
            "carrier_key",
            "dispatch_date_key",
            "delivery_date_key"
        ],
        "measures": [
            "delivery_duration_days"
        ]
    },

    "fact_shipment_events": {
        "source": "shipment_events",
        "grain": "One row per shipment event",
        "business_key": "event_id",
        "foreign_keys": [
            "event_date_key"
        ],
        "measures": [
            "event_count"
        ]
    }
}


# ============================================================
# DATE SOURCE COLUMNS
# ============================================================

DATE_SOURCE_COLUMNS = {
    "purchase_orders": [
        "order_date",
        "expected_date"
    ],

    "inventory": [
        "last_updated"
    ],

    "shipments": [
        "dispatch_date",
        "delivery_date"
    ],

    "shipment_events": [
        "event_timestamp"
    ]
}


# ============================================================
# SOURCE PRIMARY KEYS
# ============================================================

SOURCE_PRIMARY_KEYS = {
    "suppliers": "supplier_id",
    "products": "product_id",
    "warehouses": "warehouse_id",
    "purchase_orders": "po_id",
    "inventory": "inventory_id",
    "shipments": "shipment_id",
    "shipment_events": "event_id"
}


# ============================================================
# EXPECTED SOURCE RECORD COUNTS
# Used for reconciliation, not hardcoded as Gold output.
# ============================================================

EXPECTED_SOURCE_DATASETS = [
    "suppliers",
    "products",
    "warehouses",
    "purchase_orders",
    "inventory",
    "shipments",
    "shipment_events"
]


def print_gold_schema_summary():

    print("=" * 65)
    print(f"{PROJECT_NAME} - GOLD SCHEMA CONFIGURATION")
    print("=" * 65)

    print("\nDIMENSION TABLES")

    for table, config in DIMENSION_TABLES.items():
        print(
            f"{table}: "
            f"source={config['source']}, "
            f"business_key={config['business_key']}, "
            f"surrogate_key={config['surrogate_key']}"
        )

    print(f"{DATE_DIMENSION['table_name']}: Date dimension")

    print("\nFACT TABLES")

    for table, config in FACT_TABLES.items():
        print(
            f"{table}: "
            f"source={config['source']}, "
            f"grain={config['grain']}"
        )

    print("\nTotal dimensions:", len(DIMENSION_TABLES) + 1)
    print("Total fact tables:", len(FACT_TABLES))

    print("=" * 65)


if __name__ == "__main__":
    print_gold_schema_summary()
