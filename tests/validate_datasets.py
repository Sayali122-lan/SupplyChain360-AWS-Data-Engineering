
import csv
import json
from pathlib import Path
from datetime import date, datetime

ROOT = Path(__file__).resolve().parents[1]

results = []


def check(name, condition, details=""):
    results.append((name, bool(condition), details))
    status = "PASS" if condition else "FAIL"
    print(f"[{status}] {name} {details}")


def read_csv(relative_path):
    with (ROOT / relative_path).open(
        encoding="utf-8", newline=""
    ) as file:
        return list(csv.DictReader(file))


def read_json(relative_path):
    with (ROOT / relative_path).open(encoding="utf-8") as file:
        return json.load(file)


# Load datasets
suppliers = read_csv("datasets/suppliers/suppliers.csv")
products = read_csv("datasets/products/products.csv")
warehouses = read_csv("datasets/warehouses/warehouses.csv")
orders = read_csv("datasets/purchase_orders/purchase_orders.csv")
inventory = read_csv("datasets/inventory/inventory.csv")
shipments = read_json("datasets/shipments/shipments.json")
events = read_json(
    "datasets/shipment_events/shipment_events.json"
)
quality_cases = read_json(
    "datasets/quality_test_cases/data_quality_test_cases.json"
)


def unique_values(rows, field):
    values = [row[field] for row in rows]
    return len(values) == len(set(values))


# 1. Record counts
print("\n========== RECORD COUNT VALIDATION ==========")

expected_counts = [
    ("Suppliers", suppliers, 100),
    ("Products", products, 500),
    ("Warehouses", warehouses, 20),
    ("Purchase Orders", orders, 10000),
    ("Inventory", inventory, 5000),
    ("Shipments", shipments, 8000),
    ("Shipment Events", events, 20000),
    ("Quality Test Cases", quality_cases, 5)
]

for name, rows, expected in expected_counts:
    check(
        f"{name} record count",
        len(rows) == expected,
        f"Actual={len(rows)}, Expected={expected}"
    )


# 2. Primary key uniqueness
print("\n========== PRIMARY KEY VALIDATION ==========")

primary_keys = [
    ("Supplier PK", suppliers, "supplier_id"),
    ("Product PK", products, "product_id"),
    ("Warehouse PK", warehouses, "warehouse_id"),
    ("Purchase Order PK", orders, "po_id"),
    ("Inventory PK", inventory, "inventory_id"),
    ("Shipment PK", shipments, "shipment_id"),
    ("Shipment Event PK", events, "event_id")
]

for name, rows, key in primary_keys:
    check(name, unique_values(rows, key))


# 3. Foreign key validation
print("\n========== FOREIGN KEY VALIDATION ==========")

supplier_ids = {r["supplier_id"] for r in suppliers}
product_ids = {r["product_id"] for r in products}
warehouse_ids = {r["warehouse_id"] for r in warehouses}
order_ids = {r["po_id"] for r in orders}
shipment_ids = {r["shipment_id"] for r in shipments}

check(
    "Purchase Order -> Supplier",
    all(r["supplier_id"] in supplier_ids for r in orders)
)

check(
    "Purchase Order -> Product",
    all(r["product_id"] in product_ids for r in orders)
)

check(
    "Inventory -> Product",
    all(r["product_id"] in product_ids for r in inventory)
)

check(
    "Inventory -> Warehouse",
    all(r["warehouse_id"] in warehouse_ids for r in inventory)
)

check(
    "Shipment -> Purchase Order",
    all(r["po_id"] in order_ids for r in shipments)
)

check(
    "Shipment Event -> Shipment",
    all(r["shipment_id"] in shipment_ids for r in events)
)


# 4. Business rule validation
print("\n========== BUSINESS RULE VALIDATION ==========")

check(
    "Supplier rating range",
    all(2.5 <= float(r["supplier_rating"]) <= 5.0
        for r in suppliers)
)

check(
    "Positive product costs",
    all(float(r["unit_cost"]) > 0 for r in products)
)

check(
    "Positive purchase quantities",
    all(int(r["quantity"]) > 0 for r in orders)
)

check(
    "Non-negative inventory",
    all(
        int(r["available_quantity"]) >= 0
        and int(r["reserved_quantity"]) >= 0
        for r in inventory
    )
)

check(
    "Inventory quantity reconciliation",
    all(
        int(r["stock_on_hand"])
        == int(r["available_quantity"])
        + int(r["reserved_quantity"])
        for r in inventory
    )
)

# Check duplicate product/warehouse combinations
inventory_combinations = [
    (r["product_id"], r["warehouse_id"])
    for r in inventory
]

check(
    "Unique product-warehouse combinations",
    len(inventory_combinations)
    == len(set(inventory_combinations))
)


# 5. Date and timestamp validation
print("\n========== DATE VALIDATION ==========")

date_checks = []

for r in orders:
    order_date = date.fromisoformat(r["order_date"])
    expected_date = date.fromisoformat(r["expected_date"])
    date_checks.append(expected_date > order_date)

check(
    "Expected date after order date",
    all(date_checks)
)

shipment_dates_valid = True

for r in shipments:
    dispatch = datetime.fromisoformat(r["dispatch_date"])
    status = r["shipment_status"]
    delivery = r["delivery_date"]

    if status == "DELIVERED":
        if not delivery:
            shipment_dates_valid = False
        elif datetime.fromisoformat(delivery) < dispatch:
            shipment_dates_valid = False
    elif delivery:
        shipment_dates_valid = False

check(
    "Shipment delivery date consistency",
    shipment_dates_valid
)

event_dates_valid = True

for r in events:
    try:
        datetime.fromisoformat(r["event_timestamp"])
    except ValueError:
        event_dates_valid = False
        break

check(
    "Shipment event timestamp format",
    event_dates_valid
)


# 6. Final summary
print("\n========== VALIDATION SUMMARY ==========")

passed = sum(1 for _, status, _ in results if status)
failed = len(results) - passed

print(f"Total checks : {len(results)}")
print(f"Passed       : {passed}")
print(f"Failed       : {failed}")

print("\nOverall result:",
      "SUCCESS" if failed == 0 else "REQUIRES CORRECTION")

if failed:
    raise SystemExit(1)
