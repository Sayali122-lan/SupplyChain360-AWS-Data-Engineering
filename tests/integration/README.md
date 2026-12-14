
# SupplyChain360 AWS - Integration Testing

## Objective

Validate the end-to-end integration of the SupplyChain360 AWS
data engineering pipeline using existing local datasets,
Parquet outputs and monitoring audit reports.

## Test coverage

1. Source-to-Silver record reconciliation.
2. Silver-to-Gold fact record reconciliation.
3. Gold dimension surrogate-key validation.
4. Fact-to-dimension referential integrity.
5. Shipment-to-purchase-order relationship.
6. Shipment-event-to-shipment relationship.
7. Master pipeline audit validation.

## Execution

Run from the project root:

```powershell
python -m unittest discover -s tests/integration -v
```

## Dependencies

- Python
- PySpark
- Existing local Bronze, Silver and Gold outputs
- Existing master pipeline audit and pipeline logs

## Scope

Tests run against the existing local project outputs.
They do not trigger ingestion, overwrite data, or provision AWS resources.

The tests validate the outputs available at execution time.
A successful test run does not replace production AWS integration testing.
