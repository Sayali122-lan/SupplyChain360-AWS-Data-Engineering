# SupplyChain360 AWS
## Enterprise Supply Chain Data Engineering, Lakehouse & Analytics Platform

An end-to-end data engineering project demonstrating batch ingestion, data quality, Medallion Architecture, dimensional modelling, performance engineering, security controls, pipeline orchestration and analytics-ready data products.

> **Implementation status:** Core data engineering capabilities have been implemented and validated locally using Python and PySpark. AWS cloud deployment is a separate planned phase. This repository does not currently represent a production AWS deployment.

---

## 1. Project Overview

SupplyChain360 AWS is designed to demonstrate an enterprise-style supply chain data platform that consolidates operational data from multiple business domains into a structured analytical data lakehouse.

The platform processes supplier, product, warehouse, purchase order, inventory, shipment and shipment-event data.

It follows a Medallion Architecture:

- **Bronze:** Raw source data ingestion.
- **Silver:** Schema enforcement, cleansing, validation, deduplication and quarantine.
- **Gold:** Dimensional modelling and analytical fact tables.

The project also demonstrates monitoring, auditability, reliability, security controls and Spark performance optimization.

## 2. Business Objectives

- Consolidate supply chain data from multiple source datasets.
- Establish consistent schemas and data quality controls.
- Identify invalid and duplicate records.
- Build analytics-ready fact and dimension tables.
- Maintain relationships between purchase orders, shipments and shipment events.
- Demonstrate reliable pipeline execution and audit reporting.
- Apply local security and governance controls.
- Evaluate Spark execution and optimization techniques.
- Prepare the solution for a future AWS deployment.

## 3. Technology Stack

| Area | Technology |
|---|---|
| Programming | Python |
| Distributed processing | Apache Spark / PySpark |
| Data storage | CSV, JSON, Parquet |
| Data architecture | Medallion Architecture |
| Data modelling | Dimensional modelling |
| Data quality | Python and PySpark validation |
| Orchestration | Python master pipeline |
| Performance | Spark execution plans, caching and partitioning |
| Security | RBAC, masking, Fernet encryption |
| Testing | Python unittest |
| Version control | Git and GitHub |
| Cloud target | AWS (planned deployment) |

## 4. Solution Architecture

```text
                  SOURCE DATASETS
                         |
     ---------------------------------------------
     |       |        |       |       |           |
  Suppliers Products Warehouses Purchase Inventory Shipments
                                            Orders  Events
                         |
                         v
                 BRONZE INGESTION
                         |
                 Raw data storage
                         |
                         v
                SILVER TRANSFORMATION
                         |
          Schema enforcement and cleansing
          Data quality validation
          Deduplication and quarantine
                         |
                         v
                 GOLD TRANSFORMATION
                         |
             Dimensional data modelling
                         |
             -----------------------
             |                     |
         Dimensions              Facts
             |                     |
             -----------------------
                         |
                         v
              ANALYTICS-READY DATA
                         |
             Monitoring and Audit
             Performance Engineering
             Security and Governance
                         |
                         v
               FUTURE AWS DEPLOYMENT
```

The diagram represents the logical project flow. It does not imply that AWS services have already been provisioned.

## 5. Source Datasets

The project uses seven synthetic operational datasets.

| Dataset | Format | Records |
|---|---|---:|
| Suppliers | CSV | 100 |
| Products | CSV | 500 |
| Warehouses | CSV | 20 |
| Purchase Orders | CSV | 10,000 |
| Inventory | CSV | 5,000 |
| Shipments | JSON | 8,000 |
| Shipment Events | JSON | 20,000 |
| **Total** | | **43,620** |

These datasets represent supply chain operational entities and their relationships.

## 6. Medallion Architecture

### Bronze Layer

Responsibilities:
- Ingest source CSV and JSON datasets.
- Preserve source-level data.
- Maintain ingestion audit information.
- Support downstream transformations.

### Silver Layer

Responsibilities:
- Apply explicit schemas.
- Standardize and trim string values.
- Validate required fields and business rules.
- Deduplicate records.
- Separate invalid records into quarantine.
- Maintain Silver transformation audit information.

### Gold Layer

Responsibilities:
- Create analytical dimensions and fact tables.
- Generate and validate surrogate keys.
- Maintain referential integrity.
- Preserve business relationships between facts and dimensions.

Gold fact tables:

- `fact_purchase_orders`
- `fact_inventory`
- `fact_shipments`
- `fact_shipment_events`

## 7. Data Quality and Validation

The project includes validation for:
- Required fields and identifiers.
- Invalid values and dates.
- Quantity and cost constraints.
- Inventory reconciliation.
- Shipment date consistency.
- Shipment event timestamps.
- Duplicate records.
- Fact-to-dimension referential integrity.

Invalid records are handled through the quarantine mechanism rather than silently included in validated Silver outputs.

## 8. Pipeline Orchestration and Reliability

The master pipeline executes stages sequentially:

1. Bronze ingestion
2. Silver transformation
3. Gold transformation

Reliability features include:
- Centralized stage configuration.
- Stage-specific execution logs.
- Configurable retries for transient failures.
- Current-attempt-only transient error detection.
- Failure alert logging.
- Stop-on-failure behavior.
- Master pipeline audit.
- Execution metrics reporting.
- Stage and attempt duration tracking.

### Latest successful local execution

| Stage | Duration | Status |
|---|---:|---|
| Bronze ingestion | 0.56 seconds | SUCCESS |
| Silver transformation | 50.71 seconds | SUCCESS |
| Gold transformation | 65.59 seconds | SUCCESS |
| **Total** | **116.89 seconds** | **SUCCESS** |

Execution completed with three successful stages, zero failures and zero retries.

These are results from a local execution and should not be interpreted as AWS production performance.

## 9. Performance Engineering

The performance module demonstrates:

1. Parquet partitioning.
2. Predicate filtering and column pruning.
3. DataFrame caching benchmarks.
4. Logical and physical execution-plan analysis.

The experiments use existing local Gold data and are intended to demonstrate Spark performance concepts.

See [Performance Engineering](performance/README.md).

## 10. Security and Governance

The local security implementation demonstrates:

- Role-Based Access Control (RBAC).
- Dataset-level permissions.
- Sensitive data masking.
- Security audit logging.
- Fernet authenticated encryption.
- Encryption and decryption validation.

The current implementation is a local security demonstration. AWS IAM, AWS KMS and production secrets management are not yet integrated.

See [Security and Governance](security/README.md).

## 11. Testing and Validation

The project includes unit and integration tests.

Latest recorded validation:

| Test category | Passed |
|---|---:|
| Reliability tests | 5 |
| Integration tests | 7 |
| **Total in these two suites** | **12** |

Earlier project validation also recorded 16 unit tests passing, including reliability and security encryption tests. Do not add these test counts together without checking the current test discovery configuration for overlap.

### Run reliability tests

```powershell
python -m unittest tests.test_pipeline_reliability -v
```

### Run integration tests

```powershell
python -m unittest discover -s tests/integration -p "test_*.py" -v
```

### Run the full test suite

```powershell
python -m unittest discover -s tests -p "test_*.py" -v
```

Integration tests depend on existing local data and audit outputs.

## 12. Project Execution

Run commands from the repository root.

### Execute the complete pipeline

```powershell
python -m orchestration.master_pipeline
```

Run the master pipeline as a module so Python resolves the orchestration package correctly.

### Validate Python syntax

```powershell
python -m py_compile orchestration/master_pipeline.py
```

### Run performance benchmarks

```powershell
python -m performance.performance_benchmark
```

### Run integration tests

```powershell
python -m unittest discover -s tests/integration -p "test_*.py" -v
```

## 13. Monitoring and Audit Outputs

Important monitoring artifacts:

| Artifact | Location |
|---|---|
| Bronze ingestion audit | `ingestion/batch/ingestion_audit/` |
| Silver audit | `monitoring/silver_audit/` |
| Gold audit | `monitoring/gold_audit/` |
| Master pipeline audit | `monitoring/pipeline_audit/master_pipeline_audit.json` |
| Execution metrics | `monitoring/metrics/pipeline_execution_metrics.json` |
| Pipeline logs | `monitoring/pipeline_logs/` |
| Failure alerts | `monitoring/alerts/pipeline_alerts.jsonl` |
| Security audit | `monitoring/security_audit/` |
| Performance report | `monitoring/performance/` |

## 14. Repository Structure

```text
SupplyChain360-AWS-Data-Engineering/
|
|-- architecture/
|-- dashboards/
|-- datasets/
|-- data_lake/
|-- data_quality/
|-- deployment/
|-- documentation/
|   |-- execution_evidence/
|
|-- ingestion/
|   |-- api/
|   |-- batch/
|   |-- database/
|   |-- events/
|
|-- monitoring/
|   |-- alerts/
|   |-- gold_audit/
|   |-- ingestion_audit/
|   |-- metrics/
|   |-- performance/
|   |-- pipeline_audit/
|   |-- pipeline_logs/
|   |-- security_audit/
|   |-- silver_audit/
|
|-- orchestration/
|-- performance/
|-- secrets/
|-- security/
|-- tests/
|   |-- integration/
|
|-- transformations/
|   |-- bronze/
|   |-- silver/
|   |-- gold/
|
|-- warehouse/
|-- .gitignore
|-- LICENSE
|-- README.md
```

## 15. Future AWS Deployment Architecture

The target architecture can be evaluated using the following AWS services:

| Capability | Potential AWS service |
|---|---|
| Object storage | Amazon S3 |
| Data catalog | AWS Glue Data Catalog |
| ETL processing | AWS Glue / Amazon EMR |
| Workflow orchestration | AWS Step Functions |
| Scheduling | Amazon EventBridge |
| Data warehouse | Amazon Redshift |
| Querying | Amazon Athena |
| Monitoring | Amazon CloudWatch |
| Access management | AWS IAM |
| Encryption | AWS KMS |
| Secrets | AWS Secrets Manager |

These are proposed target services, not currently deployed components.

AWS deployment should follow a cost-controlled implementation plan with budget alerts, resource lifecycle management and validation of service costs before provisioning.

## 16. Current Implementation Status

| Component | Status |
|---|---|
| Synthetic source datasets | Completed |
| Bronze ingestion | Completed locally |
| Silver transformation | Completed locally |
| Gold dimensional modelling | Completed locally |
| Data quality validation | Implemented locally |
| Performance engineering | Implemented locally |
| Security controls | Implemented locally |
| Master orchestration | Completed locally |
| Reliability and retry logic | Tested locally |
| Audit and metrics reporting | Completed locally |
| AWS cloud deployment | Planned |
| Cloud-native IAM and KMS | Planned |
| Production analytics deployment | Planned |

## 17. Important Implementation Limitations

- The current pipeline runs locally using Python and PySpark.
- Local Parquet storage is not equivalent to an S3-based data lake.
- Local RBAC is not equivalent to AWS IAM.
- Local Fernet encryption is not equivalent to AWS KMS.
- Local execution metrics do not establish cloud production performance.
- Cloud deployment, service integration and production security remain separate implementation activities.

## 18. Project Objective

The objective of SupplyChain360 AWS is to demonstrate the design and implementation of a structured, reliable and analytics-ready supply chain data engineering platform, with a clear path from local validation to future cloud deployment.

---

**Project:** SupplyChain360 AWS  
**Repository:** [SupplyChain360-AWS-Data-Engineering](https://github.com/Sayali122-lan/SupplyChain360-AWS-Data-Engineering)  
**Implementation:** Local Python and PySpark  
**Cloud deployment:** Planned
