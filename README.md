# SupplyChain360 AWS
## Enterprise Supply Chain Data Engineering, Lakehouse & Analytics Platform

**An end-to-end supply chain data engineering platform demonstrating batch ingestion, data quality, lakehouse architecture, dimensional modelling, performance engineering, security, orchestration and analytics readiness.**

---

## 1. Project Overview

SupplyChain360 AWS is an enterprise-oriented supply chain data engineering project designed to consolidate and process data from multiple operational domains, including suppliers, products, warehouses, purchase orders, inventory and shipments.

The platform implements a Bronze–Silver–Gold data processing architecture using Python and PySpark. It includes automated data validation, transformation, audit logging, pipeline orchestration, reliability controls, performance experiments and local security demonstrations.

The solution is structured with an AWS-oriented target architecture. The current implementation and execution evidence are based on local Python and PySpark processing. Production AWS infrastructure deployment is a separate phase.

### Business Objectives

- Consolidate supply chain data from multiple source systems.
- Establish a structured and scalable data processing architecture.
- Improve data quality, consistency and traceability.
- Enable procurement, inventory and shipment analytics.
- Implement reliable and auditable pipeline execution.
- Demonstrate data security and governance controls.
- Prepare curated data for business intelligence reporting.

---

## 2. Project Architecture

The platform follows a Medallion Architecture.

### Bronze Layer – Raw Data Ingestion

- Ingest source CSV and JSON datasets.
- Preserve source-level data.
- Organize ingestion outputs by dataset, date and batch.
- Generate ingestion metadata and audit records.
- Support batch-oriented ingestion.

### Silver Layer – Cleansing and Validation

- Apply explicit dataset schemas.
- Standardize and clean source records.
- Validate required fields and business rules.
- Identify duplicate and invalid records.
- Support quarantine handling.
- Generate dataset-level audit reports.
- Reconcile Bronze and Silver record counts.

### Gold Layer – Business-ready Data

- Build dimensional models.
- Generate fact and dimension datasets.
- Apply surrogate keys.
- Validate fact-to-dimension relationships.
- Prepare analytical datasets for reporting.

### Architecture Flow

Source Datasets → Bronze Ingestion → Silver Transformation → Gold Transformation → Analytics and Reporting

Pipeline orchestration, monitoring, security and performance engineering support these processing layers.

---

## 3. Technology Stack

| Area | Technology |
|---|---|
| Programming | Python |
| Distributed Data Processing | Apache Spark / PySpark |
| Data Storage | CSV, JSON, Parquet |
| Data Architecture | Medallion Architecture |
| Data Modelling | Fact and Dimension Modelling |
| Data Validation | Python-based validation and PySpark |
| Orchestration | Python master pipeline |
| Monitoring | JSON and JSONL audit reports |
| Performance | Partitioning, caching, predicate filtering, column pruning |
| Security | RBAC, masking, audit logging, Fernet encryption |
| Testing | Python unittest |
| Version Control | Git and GitHub |
| Target Cloud Architecture | AWS |

---

## 4. Dataset Overview

The project uses seven synthetic supply chain datasets.

| Dataset | Records |
|---|---:|
| Suppliers | 100 |
| Products | 500 |
| Warehouses | 20 |
| Purchase Orders | 10,000 |
| Inventory | 5,000 |
| Shipments | 8,000 |
| Shipment Events | 20,000 |
| **Total** | **43,620** |

Source datasets are maintained under the `datasets/` directory.

The datasets are synthetic and intended for engineering demonstrations and testing, not production business operations.

---

## 5. Data Engineering Implementation

### Bronze Ingestion

Implemented:
- CSV and JSON ingestion.
- Batch identification and ingestion metadata.
- Dataset-level organization.
- Ingestion audit logging.

### Silver Transformation

Implemented:
- Explicit schema definitions.
- Data cleaning and standardization.
- Data quality validation.
- Duplicate handling.
- Invalid record quarantine.
- Record reconciliation.

Latest successful execution evidence:
- Bronze records: 43,620
- Silver records: 43,620
- Quarantined records: 0
- Duplicate records removed: 0
- Record reconciliation: PASSED

### Gold Transformation

Implemented:
- Dimensional modelling.
- Fact table generation.
- Dimension table generation.
- Surrogate key validation.
- Referential integrity checks.
- Business-ready analytical structures.

Fact tables:
- `fact_purchase_orders`
- `fact_inventory`
- `fact_shipments`
- `fact_shipment_events`

---

## 6. Data Quality and Validation

The platform includes validation rules covering:
- Required field checks.
- Identifier validation.
- Date and timestamp validation.
- Quantity and cost validation.
- Inventory reconciliation.
- Shipment date validation.
- Duplicate detection.
- Fact and dimension relationship validation.

Audit outputs are generated for the Bronze, Silver and Gold processing stages.

---

## 7. Master Pipeline Orchestration

The master pipeline coordinates the complete processing sequence:

1. Bronze ingestion.
2. Silver transformation.
3. Gold transformation.

Reliability capabilities include:
- Sequential stage execution.
- Configurable retry handling.
- Transient error detection.
- Separate stage execution logs.
- Stop-on-failure behavior.
- Pipeline audit generation.
- Execution metrics.
- Alert logging.

Latest successful master pipeline execution:

| Stage | Status |
|---|---|
| Bronze Ingestion | SUCCESS |
| Silver Transformation | SUCCESS |
| Gold Transformation | SUCCESS |
| Overall Pipeline | SUCCESS |

Execution duration: approximately 116.89 seconds in the recorded run.

---

## 8. Performance Engineering

Four local PySpark performance experiments have been implemented:

1. Parquet partitioning demonstration.
2. Predicate filtering and column pruning.
3. DataFrame caching benchmark.
4. Logical and physical execution plan analysis.

Performance evidence is available in:

`monitoring/performance/performance_benchmark_report.json`

These experiments demonstrate performance engineering concepts. Their timings are environment-dependent and are not production AWS benchmarks.

---

## 9. Security and Governance

The project includes local demonstrations of:

- Role-Based Access Control (RBAC).
- Dataset-level access permissions.
- Sensitive data masking.
- Security audit logging.
- Fernet-based file encryption.
- Encrypted file integrity validation.
- Incorrect-key and tampered-data detection.

Security implementation is local and does not represent production AWS IAM, AWS KMS or enterprise identity integration.

Encryption keys and credentials must not be committed to source control.

---

## 10. Testing and Validation

The project includes unit and integration tests.

Previously recorded test results:

| Test Category | Passed |
|---|---:|
| Unit Tests | 16 |
| Integration Tests | 7 |
| **Total** | **23** |

Coverage includes:
- Pipeline reliability.
- Retry behavior.
- Security encryption.
- Data reconciliation.
- Fact and dimension relationships.
- Master pipeline audit validation.

These are previously recorded results; rerun the tests against the current repository state to reconfirm them.

### Execute Tests

Run from the repository root:

```powershell
python -m unittest discover -s tests -p "test_*.py" -v
```

Run integration tests separately:

```powershell
python -m unittest discover -s tests/integration -p "test_*.py" -v
```

---

## 11. Project Structure

```text
SupplyChain360-AWS-Data-Engineering/
│
├── architecture/
│   ├── solution_architecture.md
│   ├── data_flow.md
│   └── data_model.md
│
├── dashboards/
│   └── README.md
│
├── datasets/
│   ├── suppliers/
│   ├── products/
│   ├── warehouses/
│   ├── purchase_orders/
│   ├── inventory/
│   ├── shipments/
│   └── shipment_events/
│
├── data_quality/
│
├── deployment/
│   └── README.md
│
├── documentation/
│   ├── PROJECT_DOCUMENTATION.md
│   ├── TESTING_AND_VALIDATION.md
│   ├── AWS_DEPLOYMENT_PLAN.md
│   └── execution_evidence/
│
├── ingestion/
│   └── batch/
│
├── monitoring/
│   ├── gold_audit/
│   ├── metrics/
│   ├── performance/
│   ├── pipeline_audit/
│   ├── pipeline_logs/
│   └── security_audit/
│
├── orchestration/
│
├── performance/
│
├── security/
│
├── tests/
│   └── integration/
│
├── transformations/
│   ├── bronze/
│   ├── silver/
│   └── gold/
│
├── warehouse/
│
├── .gitignore
├── LICENSE
└── README.md
```

Generated local data lake outputs are excluded from GitHub. The pipeline regenerates these outputs when executed locally.

---

## 12. Installation and Execution

### Prerequisites

- Python installed.
- Git installed.
- Project dependencies installed.
- Sufficient local disk space for Spark processing.

### Clone Repository

```powershell
git clone https://github.com/Sayali122-lan/SupplyChain360-AWS-Data-Engineering.git

cd SupplyChain360-AWS-Data-Engineering
```

### Install Dependencies

Install the required project dependencies available in your environment. For example:

```powershell
python -m pip install pyspark cryptography
```

### Execute Master Pipeline

Run from the repository root:

```powershell
python -m orchestration.master_pipeline
```

### Execute Performance Experiments

```powershell
python -m performance.performance_benchmark
```

### Execute Security Modules

```powershell
python -m security.access_control

python -m security.data_masking

python -m security.security_audit
```

### Validate Python Syntax

```powershell
python -m compileall -q .
```

---

## 13. Monitoring and Audit Evidence

Important monitoring outputs include:

| Artifact | Location |
|---|---|
| Bronze ingestion audit | `ingestion/batch/ingestion_audit/` |
| Silver transformation audit | `monitoring/silver_audit/` |
| Gold transformation audit | `monitoring/gold_audit/` |
| Master pipeline audit | `monitoring/pipeline_audit/` |
| Pipeline execution metrics | `monitoring/metrics/` |
| Performance benchmark report | `monitoring/performance/` |
| Security audit | `monitoring/security_audit/` |

These reports provide execution traceability and validation evidence.

---

## 14. AWS Deployment Scope

The project is designed around an AWS-oriented target architecture.

Potential cloud service mappings include:

| Engineering Capability | AWS Target Service |
|---|---|
| Object Storage | Amazon S3 |
| Data Catalog | AWS Glue Data Catalog |
| ETL Processing | AWS Glue / Amazon EMR |
| Orchestration | AWS Step Functions |
| Scheduling | Amazon EventBridge |
| Monitoring | Amazon CloudWatch |
| Access Management | AWS IAM |
| Encryption and Key Management | AWS KMS |
| Analytics | Amazon Athena / Amazon Redshift |
| Business Intelligence | Amazon QuickSight |

**Deployment status:** The current project has been implemented and validated using local Python and PySpark processing. The above AWS services are proposed architectural mappings and have not been provisioned or deployed as part of the current local implementation.

Actual cloud deployment requires separate infrastructure configuration, credentials, integration, security controls and cost approval.

---

## 15. Current Project Status

| Component | Implementation Status |
|---|---|
| Synthetic data generation | Completed |
| Bronze ingestion | Completed |
| Silver transformation | Completed |
| Gold dimensional modelling | Completed |
| Data quality validation | Completed |
| Master orchestration | Completed |
| Reliability and retry handling | Completed |
| Performance experiments | Completed |
| Local security controls | Completed |
| Unit and integration testing | Completed in recorded test run |
| Architecture documentation | Completed |
| Dashboard design documentation | Completed |
| Production AWS deployment | Not yet implemented |
| Power BI dashboard development | Not yet implemented |

---

## 16. Key Engineering Outcomes

- Processed 43,620 synthetic supply chain records.
- Implemented a complete Bronze–Silver–Gold local data pipeline.
- Established fact and dimension data models.
- Implemented data quality and reconciliation controls.
- Built a reliable sequential master pipeline.
- Added performance engineering experiments.
- Demonstrated local security and governance controls.
- Established audit and execution monitoring.
- Published source code and supporting evidence through GitHub.

---

## 17. Repository

**GitHub:**
https://github.com/Sayali122-lan/SupplyChain360-AWS-Data-Engineering

---

## 18. Disclaimer

SupplyChain360 AWS is an engineering demonstration and portfolio project using synthetic data.

Local implementation results must not be interpreted as evidence of production AWS deployment, production security certification, or real-world supply chain operational performance.

---

**Project:** SupplyChain360 AWS
**Category:** Data Engineering | Lakehouse | Supply Chain Analytics
**Implementation:** Local Python and PySpark  
**Architecture Direction:** AWS Cloud
**Repository:** GitHub
