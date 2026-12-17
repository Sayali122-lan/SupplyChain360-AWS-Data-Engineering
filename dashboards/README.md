# SupplyChain360 AWS – Business Intelligence Dashboards

## 1. Objective

Define the business intelligence and reporting layer for the
SupplyChain360 AWS Supply Chain Data Engineering Platform.

The planned reporting solution uses Power BI with curated Gold-layer
data as its analytical source.

## 2. Proposed Dashboard Pages

### 2.1 Executive Overview
- Total purchase orders
- Procurement value
- Inventory value
- Shipment status overview
- Overall supply chain KPIs

### 2.2 Supplier Performance
- Supplier performance indicators
- Supplier ratings
- Purchase order fulfillment
- Delivery performance

### 2.3 Inventory Analytics
- Inventory availability
- Warehouse stock distribution
- Inventory value
- Reorder requirements

### 2.4 Shipment Analytics
- Shipment status distribution
- Delivery duration
- Delayed shipments
- Shipment event analysis

## 3. Data Sources

The planned dashboards will use validated Gold-layer fact and
dimension datasets.

- fact_purchase_orders
- fact_inventory
- fact_shipments
- fact_shipment_events

Exact measures and relationships must be validated against the
actual Gold schemas before Power BI implementation.

## 4. Implementation Status

Status: Dashboard design documented.

Power BI dashboard development and publication have not yet
been completed.

## 5. Deployment Scope

The current project uses local Python and PySpark processing.
Power BI connectivity and AWS-hosted dashboard deployment are
separate implementation activities.
