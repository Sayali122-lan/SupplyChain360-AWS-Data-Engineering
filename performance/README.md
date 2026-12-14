# SupplyChain360 AWS – Performance Engineering

## Purpose
This module demonstrates local PySpark performance techniques against the existing Gold Parquet fact tables. It does not modify Bronze, Silver, or Gold source data and does not provision AWS resources.

## Experiments
1. Parquet partitioning demonstration using `fact_purchase_orders`, partitioned by `status`.
2. Predicate filtering and column selection using `fact_shipments`.
3. Repeated-action timing with and without DataFrame caching.
4. Logical and physical execution-plan capture for a filtered purchase-order query.

## Prerequisites
- Run the existing Bronze → Silver → Gold pipeline successfully.
- Python and the project's existing PySpark environment must be available.
- Expected Gold inputs:
  - `data_lake/gold/facts/fact_purchase_orders`
  - `data_lake/gold/facts/fact_inventory`
  - `data_lake/gold/facts/fact_shipments`
  - `data_lake/gold/facts/fact_shipment_events`

## Run from repository root
```powershell
python -m py_compile performance/*.py
python -m performance.performance_benchmark
```

## Outputs
- `performance/output/partitioned_purchase_orders/`
- `performance/output/purchase_orders_execution_plan.txt`
- `monitoring/performance/performance_benchmark_report.json`

Generated Parquet output is a local experiment artifact. Do not commit generated Spark data directories or temporary files. Commit the Python source, README and selected JSON report/plan evidence only.

## Interpretation notes
- A partitioning demonstration is not proof that the chosen partition key is optimal for production. Production partition design depends on table size, cardinality, skew, file sizes and query patterns.
- Small local datasets can make timing comparisons noisy. Caching is most useful when a DataFrame is reused across multiple actions.
- Predicate and column pruning should be verified in the physical plan; actual I/O savings depend on file format, statistics and Spark's scan implementation.
- The module uses the existing local Gold data and incurs no AWS charges.
