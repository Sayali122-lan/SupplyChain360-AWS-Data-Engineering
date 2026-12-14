
# SupplyChain360 AWS – Deployment Plan

## 1. Objective

Define a future AWS deployment approach for the locally validated SupplyChain360 data engineering platform.

This document describes a target architecture, not an existing cloud deployment.

## 2. Proposed AWS Services

| Capability | Proposed AWS service |
|---|---|
| Data lake storage | Amazon S3 |
| ETL processing | AWS Glue or Amazon EMR |
| Metadata catalog | AWS Glue Data Catalog |
| Workflow orchestration | AWS Step Functions |
| Scheduling | Amazon EventBridge |
| Data warehouse | Amazon Redshift |
| SQL querying | Amazon Athena |
| Monitoring | Amazon CloudWatch |
| Identity and access | AWS IAM |
| Encryption | AWS KMS |
| Secrets management | AWS Secrets Manager |

## 3. Proposed Deployment Phases

### Phase 1 – Cloud Foundation
- Create an AWS account and controlled environment.
- Define region and resource naming standards.
- Configure budget alerts.
- Establish IAM roles and least-privilege policies.

### Phase 2 – Data Lake
- Create S3 storage buckets.
- Establish Bronze, Silver and Gold prefixes.
- Configure encryption and lifecycle policies.

### Phase 3 – Data Processing
- Evaluate AWS Glue or EMR for PySpark processing.
- Adapt local storage paths to S3.
- Validate schema and data quality rules.

### Phase 4 – Orchestration
- Evaluate Step Functions for stage orchestration.
- Configure retries, failure handling and notifications.

### Phase 5 – Analytics
- Evaluate Athena or Redshift for analytical queries.
- Connect a reporting layer after data validation.

### Phase 6 – Monitoring and Security
- Configure CloudWatch monitoring.
- Integrate IAM and KMS.
- Move secrets to managed secret storage.

## 4. Cost Controls

- Use budget alerts before provisioning resources.
- Prefer on-demand execution for experiments.
- Avoid always-on compute.
- Set S3 lifecycle and cleanup policies.
- Review service pricing and regional costs before deployment.
- Shut down temporary resources after testing.

## 5. Deployment Readiness

The local Python and PySpark implementation provides a foundation for future AWS integration.

The following remain future work:

- S3 integration.
- Cloud-native processing.
- AWS orchestration.
- IAM and KMS integration.
- Cloud monitoring.
- Production deployment validation.

## 6. Deployment Status

AWS deployment has not yet been performed. All AWS services listed in this document are proposed target services.
