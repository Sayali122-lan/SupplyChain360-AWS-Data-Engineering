
# SupplyChain360 AWS – Data Model Documentation

## 1. Overview

The Gold layer implements a dimensional data model for supply chain analytics.

It contains five dimension tables and four fact tables.

The model is designed to support analysis of suppliers, products, warehouses, purchase orders, inventory, shipments and shipment events.

## 2. Dimension Tables

| Dimension | Purpose |
|---|---|
| dim_supplier | Supplier reference information |
| dim_product | Product reference information |
| dim_warehouse | Warehouse reference information |
| dim_carrier | Carrier reference information |
| dim_date | Date-based analytical attributes |

### Dimension modelling concepts

- Surrogate keys provide warehouse-level identifiers.
- Dimensions provide descriptive business context.
- Fact tables use dimension keys to establish relationships.
- The date dimension supports time-based analysis.

## 3. Fact Tables

| Fact table | Business purpose |
|---|---|
| fact_purchase_orders | Purchase order transactions and measures |
| fact_inventory | Inventory quantities and related measures |
| fact_shipments | Shipment transactions and delivery measures |
| fact_shipment_events | Shipment tracking event records |

## 4. Logical Data Model

```mermaid
erDiagram
    DIM_SUPPLIER ||--o{ FACT_PURCHASE_ORDERS : supplier
    DIM_PRODUCT ||--o{ FACT_PURCHASE_ORDERS : product
    DIM_WAREHOUSE ||--o{ FACT_PURCHASE_ORDERS : warehouse
    DIM_DATE ||--o{ FACT_PURCHASE_ORDERS : order_date

    DIM_PRODUCT ||--o{ FACT_INVENTORY : product
    DIM_WAREHOUSE ||--o{ FACT_INVENTORY : warehouse

    DIM_CARRIER ||--o{ FACT_SHIPMENTS : carrier
    DIM_DATE ||--o{ FACT_SHIPMENTS : shipment_date

    FACT_SHIPMENTS ||--o{ FACT_SHIPMENT_EVENTS : shipment
```

Note: This is a conceptual relationship diagram. Confirm the exact foreign-key columns and cardinalities against the implemented Gold schemas before treating it as a physical database ERD.

## 5. Fact and Dimension Relationships

### Purchase Orders
Purchase order facts provide transactional measures and connect to relevant supplier, product, warehouse and date dimensions where those keys are implemented.

### Inventory
Inventory facts provide inventory-level measures and connect to product and warehouse dimensions.

### Shipments
Shipment facts contain shipment-level measures and connect to the relevant carrier and date dimensions where implemented.

### Shipment Events
Shipment event facts represent tracking events associated with shipments.

## 6. Data Integrity

The Gold transformation validates:

- Dimension surrogate key generation.
- Fact-to-dimension referential integrity.
- Shipment-to-purchase-order relationships.
- Shipment-event-to-shipment relationships.
- Duplicate records.
- Silver-to-Gold fact reconciliation.

## 7. Latest Verified Gold Execution

| Metric | Result |
|---|---:|
| Dimension tables | 5 |
| Fact tables | 4 |
| Fact records | 43,000 |
| Data quality checks | 43 passed |
| Overall status | SUCCESS |

These values describe the recorded local Gold transformation execution.

## 8. Storage Format

The current Gold datasets are stored locally in Parquet format.

The data model is designed to support future analytical consumption and can be mapped to a cloud data warehouse in a separate deployment phase.

## 9. Implementation Limitations

- This document describes the implemented logical model.
- Exact physical column names should be taken from the Gold schema definitions.
- No Amazon Redshift deployment is currently claimed.
- Cloud warehouse constraints and optimization remain future implementation work.
