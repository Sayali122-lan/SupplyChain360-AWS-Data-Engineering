
# SupplyChain360 AWS – Solution Architecture

## 1. Project Overview

SupplyChain360 is an enterprise-oriented supply chain data engineering and analytics platform.

The current implementation demonstrates the data engineering architecture using local Python and PySpark. AWS cloud deployment is a planned extension.

## 2. Architecture Layers

### Source Layer
- Suppliers
- Products
- Warehouses
- Purchase Orders
- Inventory
- Shipments
- Shipment Events

### Bronze Layer
- Batch ingestion
- CSV and JSON processing
- Batch identification
- SHA-256 checksum validation
- Ingestion audit logging

### Silver Layer
- Explicit schema enforcement
- Data standardization
- Data quality validation
- Duplicate handling
- Invalid-record quarantine
- Transformation audit

### Gold Layer
- Dimensional modelling
- Fact and dimension tables
- Surrogate key generation
- Referential integrity
- Business-level data validation

### Performance Engineering
- Parquet partitioning
- Predicate pushdown
- Column pruning
- DataFrame caching
- Spark execution plan analysis

### Security and Governance
- Role-based access control
- Sensitive data masking
- Security audit logging
- Local file encryption

### Orchestration and Monitoring
- Master pipeline orchestration
- Sequential stage execution
- Configurable retry handling
- Stage-level logs
- Execution metrics
- Pipeline audit reports

## 3. End-to-End Data Flow

```mermaid
flowchart TD
    A[Supply Chain Source Datasets] --> B[Bronze Ingestion]
    B --> C[Bronze Data Lake]
    C --> D[Silver Transformation]
    D --> E{Data Quality Validation}
    E -->|Valid| F[Silver Data Layer]
    E -->|Invalid| G[Quarantine]
    F --> H[Gold Transformation]
    H --> I[Dimension Tables]
    H --> J[Fact Tables]
    I --> K[Gold Analytics Layer]
    J --> K
    K --> L[Analytics and Reporting - Planned]
    
    M[Master Pipeline Orchestration] --> B
    M --> D
    M --> H
    N[Monitoring and Audit] --> M
    O[Security and Governance] --> F
    O --> K
    P[Performance Engineering] --> K
```

## 4. Current Technology Stack

| Component | Technology |
|---|---|
| Programming | Python |
| Processing | Apache Spark / PySpark |
| Storage format | CSV, JSON, Parquet |
| Data architecture | Medallion Architecture |
| Data modelling | Star Schema |
| Data quality | Python and PySpark validation |
| Orchestration | Python master pipeline |
| Monitoring | JSON audit and execution metrics |
| Security | Python RBAC and Fernet encryption |
| Version control | Git and GitHub |

## 5. Planned AWS Mapping

| Current capability | Planned AWS service |
|---|---|
| Local data lake | Amazon S3 |
| PySpark processing | AWS Glue / Amazon EMR |
| Pipeline orchestration | AWS Step Functions |
| Metadata catalog | AWS Glue Data Catalog |
| Data warehouse | Amazon Redshift |
| Monitoring | Amazon CloudWatch |
| Encryption and key management | AWS KMS |
| Access management | AWS IAM |
| Analytics | Amazon QuickSight |

## 6. Deployment Status

The current implementation runs locally.

AWS service integration, cloud deployment, IAM policies, and production infrastructure provisioning are not yet implemented.
