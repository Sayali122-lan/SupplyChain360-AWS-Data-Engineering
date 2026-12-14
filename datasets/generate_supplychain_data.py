
import csv
import json
import random
from datetime import date, datetime, timedelta
from pathlib import Path

# --------------------------------------------------
# SUPPLYCHAIN360 - SYNTHETIC DATA GENERATOR
# --------------------------------------------------

random.seed(360)

ROOT = Path(__file__).resolve().parent

COUNTRIES = [
    "India", "USA", "Germany", "UK", "China",
    "Japan", "France", "Singapore", "Australia"
]

CATEGORIES = [
    "Electronics", "Raw Materials", "Packaging",
    "Machinery", "Automotive", "Chemicals",
    "Textiles", "Consumables"
]

CARRIERS = [
    "DHL", "FedEx", "UPS", "BlueDart",
    "Maersk", "DB Schenker"
]

STATUSES = ["IN_TRANSIT", "DELIVERED", "DELAYED"]

START_DATE = date(2025, 1, 1)
END_DATE = date(2026, 12, 1)


def random_date():
    days = (END_DATE - START_DATE).days
    return START_DATE + timedelta(days=random.randint(0, days))


def random_timestamp(start_date, max_days=10):
    value = datetime.combine(start_date, datetime.min.time())
    value += timedelta(
        days=random.randint(0, max_days),
        hours=random.randint(0, 23),
        minutes=random.randint(0, 59)
    )
    return value.isoformat(timespec="seconds")


def save_csv(relative_path, records):
    path = ROOT / relative_path
    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=list(records[0].keys()))
        writer.writeheader()
        writer.writerows(records)

    print(f"Created {relative_path}: {len(records):,} records")


def save_json(relative_path, records):
    path = ROOT / relative_path
    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open("w", encoding="utf-8") as file:
        json.dump(records, file, indent=2)

    print(f"Created {relative_path}: {len(records):,} records")


# --------------------------------------------------
# 1. SUPPLIERS - 100 RECORDS
# --------------------------------------------------

suppliers = []

for i in range(1, 101):
    suppliers.append({
        "supplier_id": f"SUP{i:04d}",
        "supplier_name": f"Supplier Corporation {i:03d}",
        "country": random.choice(COUNTRIES),
        "supplier_rating": round(random.uniform(2.5, 5.0), 2),
        "registration_date": random_date().isoformat(),
        "source_system": "SUPPLIER_API"
    })

save_csv("suppliers/suppliers.csv", suppliers)


# --------------------------------------------------
# 2. PRODUCTS - 500 RECORDS
# --------------------------------------------------

products = []

for i in range(1, 501):
    products.append({
        "product_id": f"PRD{i:05d}",
        "product_name": f"Supply Product {i:04d}",
        "category": random.choice(CATEGORIES),
        "unit_cost": round(random.uniform(5, 5000), 2),
        "reorder_level": random.randint(20, 200),
        "source_system": "PRODUCT_MASTER"
    })

save_csv("products/products.csv", products)


# --------------------------------------------------
# 3. WAREHOUSES - 20 RECORDS
# --------------------------------------------------

cities = [
    "Mumbai", "Pune", "Delhi", "Bengaluru", "Chennai",
    "Hyderabad", "Kolkata", "Ahmedabad", "Jaipur",
    "Singapore", "London", "Berlin", "New York",
    "Tokyo", "Paris", "Sydney", "Dubai", "Frankfurt",
    "Manchester", "Shanghai"
]

warehouses = []

for i in range(1, 21):
    warehouses.append({
        "warehouse_id": f"WH{i:03d}",
        "warehouse_name": f"Regional Warehouse {i:02d}",
        "city": cities[i - 1],
        "country": random.choice(COUNTRIES),
        "capacity": random.randint(10000, 100000),
        "source_system": "WAREHOUSE_SYSTEM"
    })

save_csv("warehouses/warehouses.csv", warehouses)


# --------------------------------------------------
# 4. PURCHASE ORDERS - 10,000 RECORDS
# --------------------------------------------------

purchase_orders = []

for i in range(1, 10001):
    order_date = random_date()
    quantity = random.randint(10, 2000)

    purchase_orders.append({
        "po_id": f"PO{i:07d}",
        "supplier_id": random.choice(suppliers)["supplier_id"],
        "product_id": random.choice(products)["product_id"],
        "quantity": quantity,
        "unit_price": round(random.uniform(10, 5000), 2),
        "order_date": order_date.isoformat(),
        "expected_date": (
            order_date + timedelta(days=random.randint(7, 30))
        ).isoformat(),
        "status": random.choice([
            "OPEN", "APPROVED", "PROCESSING", "COMPLETED"
        ]),
        "last_updated": random_timestamp(order_date, 20),
        "source_system": "PROCUREMENT_SYSTEM"
    })

save_csv("purchase_orders/purchase_orders.csv", purchase_orders)


# --------------------------------------------------
# 5. INVENTORY - 5,000 RECORDS
# 250 PRODUCTS x 20 WAREHOUSES
# --------------------------------------------------

inventory = []

for product in products[:250]:
    for warehouse in warehouses:
        available = random.randint(0, 1000)
        reserved = random.randint(0, available)

        inventory.append({
            "inventory_id": f"INV{len(inventory) + 1:07d}",
            "warehouse_id": warehouse["warehouse_id"],
            "product_id": product["product_id"],
            "available_quantity": available,
            "reserved_quantity": reserved,
            "stock_on_hand": available + reserved,
            "last_updated": random_timestamp(random_date(), 5),
            "source_system": "INVENTORY_SYSTEM"
        })

save_csv("inventory/inventory.csv", inventory)


# --------------------------------------------------
# 6. SHIPMENTS - 8,000 RECORDS
# --------------------------------------------------

shipments = []

for i, po in enumerate(purchase_orders[:8000], start=1):
    dispatch_date = datetime.fromisoformat(
        random_timestamp(date.fromisoformat(po["order_date"]), 5)
    )

    status = random.choice(STATUSES)

    delivery_date = ""

    if status == "DELIVERED":
        delivery_date = (
            dispatch_date + timedelta(days=random.randint(2, 15))
        ).isoformat(timespec="seconds")

    shipments.append({
        "shipment_id": f"SHP{i:07d}",
        "po_id": po["po_id"],
        "carrier": random.choice(CARRIERS),
        "origin": random.choice(cities),
        "destination": random.choice(cities),
        "shipment_status": status,
        "dispatch_date": dispatch_date.isoformat(timespec="seconds"),
        "delivery_date": delivery_date,
        "last_updated": (
            dispatch_date + timedelta(days=random.randint(1, 5))
        ).isoformat(timespec="seconds")
    })

save_json("shipments/shipments.json", shipments)


# --------------------------------------------------
# 7. SHIPMENT EVENTS - 20,000 RECORDS
# Two events per shipment + 4,000 updates
# --------------------------------------------------

shipment_events = []
event_number = 1

for shipment in shipments:
    dispatch = datetime.fromisoformat(shipment["dispatch_date"])

    shipment_events.append({
        "event_id": f"EVT{event_number:08d}",
        "shipment_id": shipment["shipment_id"],
        "event_type": "DISPATCHED",
        "event_timestamp": dispatch.isoformat(timespec="seconds"),
        "location": shipment["origin"],
        "source_system": "LOGISTICS_EVENT_API"
    })
    event_number += 1

    if shipment["shipment_status"] == "DELIVERED":
        event_type = "DELIVERED"
    elif shipment["shipment_status"] == "DELAYED":
        event_type = "DELAY_REPORTED"
    else:
        event_type = "IN_TRANSIT_UPDATE"

    event_time = dispatch + timedelta(hours=random.randint(12, 72))

    shipment_events.append({
        "event_id": f"EVT{event_number:08d}",
        "shipment_id": shipment["shipment_id"],
        "event_type": event_type,
        "event_timestamp": event_time.isoformat(timespec="seconds"),
        "location": shipment["destination"],
        "source_system": "LOGISTICS_EVENT_API"
    })
    event_number += 1


# Add 4,000 additional shipment tracking updates

for i in range(4000):
    shipment = random.choice(shipments)
    dispatch = datetime.fromisoformat(shipment["dispatch_date"])

    event_time = dispatch + timedelta(
        hours=random.randint(1, 240)
    )

    shipment_events.append({
        "event_id": f"EVT{event_number:08d}",
        "shipment_id": shipment["shipment_id"],
        "event_type": "LOCATION_UPDATE",
        "event_timestamp": event_time.isoformat(timespec="seconds"),
        "location": random.choice(cities),
        "source_system": "LOGISTICS_EVENT_API"
    })
    event_number += 1

save_json("shipment_events/shipment_events.json", shipment_events)


# --------------------------------------------------
# 8. DATA QUALITY TEST CASES
# Separate from clean source datasets
# --------------------------------------------------

quality_cases = [
    {
        "test_case_id": "DQ001",
        "scenario": "MISSING_SUPPLIER_ID",
        "dataset": "purchase_orders",
        "description": "Purchase order has a missing supplier ID",
        "expected_result": "QUARANTINE"
    },
    {
        "test_case_id": "DQ002",
        "scenario": "DUPLICATE_PURCHASE_ORDER",
        "dataset": "purchase_orders",
        "description": "Duplicate purchase order identifier",
        "expected_result": "DEDUPLICATE"
    },
    {
        "test_case_id": "DQ003",
        "scenario": "NEGATIVE_INVENTORY",
        "dataset": "inventory",
        "description": "Inventory quantity is negative",
        "expected_result": "QUARANTINE"
    },
    {
        "test_case_id": "DQ004",
        "scenario": "INVALID_SHIPMENT_STATUS",
        "dataset": "shipments",
        "description": "Shipment has an unsupported status",
        "expected_result": "QUARANTINE"
    },
    {
        "test_case_id": "DQ005",
        "scenario": "INVALID_EVENT_TIMESTAMP",
        "dataset": "shipment_events",
        "description": "Shipment event contains an invalid timestamp",
        "expected_result": "QUARANTINE"
    }
]

save_json("quality_test_cases/data_quality_test_cases.json", quality_cases)


# --------------------------------------------------
# 9. GENERATION SUMMARY
# --------------------------------------------------

summary = {
    "project": "SupplyChain360 AWS",
    "generation_seed": 360,
    "generated_at": datetime.now().isoformat(timespec="seconds"),
    "datasets": {
        "suppliers": len(suppliers),
        "products": len(products),
        "warehouses": len(warehouses),
        "purchase_orders": len(purchase_orders),
        "inventory": len(inventory),
        "shipments": len(shipments),
        "shipment_events": len(shipment_events),
        "quality_test_cases": len(quality_cases)
    },
    "total_business_records": (
        len(suppliers)
        + len(products)
        + len(warehouses)
        + len(purchase_orders)
        + len(inventory)
        + len(shipments)
        + len(shipment_events)
    )
}

save_json("generation_summary.json", [summary])

print("\n========================================")
print("SUPPLYCHAIN360 DATA GENERATION COMPLETED")
print("========================================")
print(f"Total business records: {summary['total_business_records']:,}")
print("All datasets saved successfully.")
