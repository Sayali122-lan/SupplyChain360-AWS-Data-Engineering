
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType
)

# 1. SUPPLIERS
SUPPLIERS_SCHEMA = StructType([
    StructField("supplier_id", StringType(), True),
    StructField("supplier_name", StringType(), True),
    StructField("country", StringType(), True),
    StructField("supplier_rating", DoubleType(), True),
    StructField("registration_date", StringType(), True),
    StructField("source_system", StringType(), True)
])

# 2. PRODUCTS
PRODUCTS_SCHEMA = StructType([
    StructField("product_id", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("unit_cost", DoubleType(), True),
    StructField("reorder_level", IntegerType(), True),
    StructField("source_system", StringType(), True)
])

# 3. WAREHOUSES
WAREHOUSES_SCHEMA = StructType([
    StructField("warehouse_id", StringType(), True),
    StructField("warehouse_name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("country", StringType(), True),
    StructField("capacity", IntegerType(), True),
    StructField("source_system", StringType(), True)
])

# 4. PURCHASE ORDERS
PURCHASE_ORDERS_SCHEMA = StructType([
    StructField("po_id", StringType(), True),
    StructField("supplier_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("order_date", StringType(), True),
    StructField("expected_date", StringType(), True),
    StructField("status", StringType(), True),
    StructField("last_updated", StringType(), True),
    StructField("source_system", StringType(), True)
])

# 5. INVENTORY
INVENTORY_SCHEMA = StructType([
    StructField("inventory_id", StringType(), True),
    StructField("warehouse_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("available_quantity", IntegerType(), True),
    StructField("reserved_quantity", IntegerType(), True),
    StructField("stock_on_hand", IntegerType(), True),
    StructField("last_updated", StringType(), True),
    StructField("source_system", StringType(), True)
])

# 6. SHIPMENTS
SHIPMENTS_SCHEMA = StructType([
    StructField("shipment_id", StringType(), True),
    StructField("po_id", StringType(), True),
    StructField("carrier", StringType(), True),
    StructField("origin", StringType(), True),
    StructField("destination", StringType(), True),
    StructField("shipment_status", StringType(), True),
    StructField("dispatch_date", StringType(), True),
    StructField("delivery_date", StringType(), True),
    StructField("last_updated", StringType(), True)
])

# 7. SHIPMENT EVENTS
SHIPMENT_EVENTS_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("shipment_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_timestamp", StringType(), True),
    StructField("location", StringType(), True),
    StructField("source_system", StringType(), True)
])

print("All 7 Silver schemas defined successfully.")
