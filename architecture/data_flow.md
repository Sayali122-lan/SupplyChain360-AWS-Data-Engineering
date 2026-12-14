
# SupplyChain360 AWS – Data Flow Documentation

## 1. Overview

This document describes how supply chain data moves through the Bronze, Silver and Gold layers of the SupplyChain360 platform.

The current implementation uses local Python and PySpark processing.

## 2. Source Data Inventory

| Dataset | Format | Records |
|---|---|---:|
| Suppliers | CSV | 100 |
| Products | CSV | 500 |
| Warehouses | CSV | 20 |
| Purchase Orders | CSV | 10,000 |
| Inventory | CSV | 5,000 |
| Shipments | JSON | 8,000 |
| Shipment Events | JSON | 20,000 |
| Total | | 43,620 |

## 3. Bronze Data Flow

1. Read source CSV and JSON datasets.
2. Generate ingestion batch identifiers.
3. Process each dataset using the ingestion modules.
4. Store raw data in the local Bronze data lake.
5. Record ingestion metadata and checksums.
6. Generate ingestion audit records.

## 4. Silver Data Flow

1. Identify the latest Bronze ingestion batch.
2. Read source datasets using explicit schemas.
3. Standardize string values.
4. Apply required-field and business-rule validations.
5. Remove duplicate records.
6. Route invalid records to quarantine.
7. Write validated records to Silver Parquet storage.
8. Generate Silver audit and reconciliation results.

Latest verified execution:
- Bronze records: 43,620
- Silver records: 43,620
- Quarantined records: 0
- Duplicate records removed: 0
- Dataset reconciliation: PASSED

## 5. Gold Data Flow

1. Read validated Silver datasets.
2. Create analytical dimension tables.
3. Generate surrogate keys.
4. Create fact tables.
5. Apply fact-to-dimension relationship checks.
6. Validate business relationships.
7. Write Gold outputs in Parquet format.
8. Generate Gold transformation audit results.

### Dimension tables

- dim_supplier
- dim_product
- dim_warehouse
- dim_carrier
- dim_date

### Fact tables

- fact_purchase_orders
- fact_inventory
- fact_shipments
- fact_shipment_events

## 6. Pipeline Orchestration

The master pipeline runs these stages sequentially:

```text
BRONZE_INGESTION
       |
       v
SILVER_TRANSFORMATION
       |
       v
GOLD_TRANSFORMATION
       |
       v
PIPELINE COMPLETION
```

Reliability features:
- Configurable retries for transient failures.
- Stage-specific execution logs.
- Failure detection.
- Stop-on-failure behavior.
- Pipeline audit generation.
- Execution metrics generation.

## 7. Monitoring Outputs

| Output | Location |
|---|---|
| Bronze audit | ingestion/batch/ingestion_audit/ |
| Silver audit | monitoring/silver_audit/ |
| Gold audit | monitoring/gold_audit/ |
| Pipeline audit | monitoring/pipeline_audit/ |
| Metrics | monitoring/metrics/ |
| Alerts | monitoring/alerts/ |
| Logs | monitoring/pipeline_logs/ |

## 8. Latest End-to-End Execution

| Stage | Status | Duration |
|---|---|---:|
| Bronze | SUCCESS | 0.56 sec |
| Silver | SUCCESS | 50.71 sec |
| Gold | SUCCESS | 65.59 sec |
| Total | SUCCESS | 116.89 sec |

These measurements represent the verified local execution on 14 December 2026, not AWS cloud execution.
