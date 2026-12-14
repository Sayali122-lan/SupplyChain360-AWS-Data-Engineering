
# SupplyChain360 AWS – Project Documentation

## 1. Project Summary

SupplyChain360 AWS is an enterprise-oriented supply chain data engineering and analytics platform.

It demonstrates ingestion, transformation, validation, dimensional modelling, orchestration, performance engineering, security and monitoring.

The current implementation is developed and executed locally using Python and PySpark.

## 2. Business Scope

The platform processes seven supply chain datasets:

- Suppliers
- Products
- Warehouses
- Purchase Orders
- Inventory
- Shipments
- Shipment Events

Total source records: 43,620.

## 3. Technical Architecture

The project follows Medallion Architecture.

### Bronze
Raw CSV and JSON ingestion with batch tracking and audit records.

### Silver
Schema enforcement, cleansing, validation, deduplication and quarantine.

### Gold
Five dimensions and four fact tables for analytical processing.

## 4. Main Project Modules

| Module | Responsibility |
|---|---|
| ingestion | Source data ingestion |
| transformations/bronze | Bronze layer processing |
| transformations/silver | Cleansing and validation |
| transformations/gold | Dimensional modelling |
| data_quality | Data quality rules |
| orchestration | Master pipeline and reliability |
| performance | Spark optimization experiments |
| security | RBAC, masking and encryption |
| monitoring | Audit, metrics, alerts and logs |
| tests | Unit and integration testing |

## 5. Execution

Run from the repository root:

```powershell
python -m orchestration.master_pipeline
```

## 6. Main Outputs

- Bronze, Silver and Gold Parquet datasets.
- Ingestion and transformation audit reports.
- Master pipeline audit.
- Execution metrics.
- Reliability alerts.
- Performance benchmark report.

## 7. Current Implementation Scope

The implemented solution currently runs locally using Python and PySpark.

AWS cloud integration and production deployment are separate planned activities.

## 8. Related Documentation

- Solution architecture: `architecture/solution_architecture.md`
- Data flow: `architecture/data_flow.md`
- Data model: `architecture/data_model.md`
- Security: `security/README.md`
- Performance: `performance/README.md`
- Integration tests: `tests/integration/README.md`
