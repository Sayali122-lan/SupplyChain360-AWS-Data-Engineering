"""Compare repeated actions with and without DataFrame caching."""
from time import perf_counter

from performance.performance_config import FACT_TABLES

def _timed_count(df):
    start = perf_counter()
    count = df.count()
    return count, round(perf_counter() - start, 6)

def run_caching_benchmark(spark):
    df = spark.read.parquet(str(FACT_TABLES["fact_purchase_orders"]))

    uncached_first_count, uncached_first_seconds = _timed_count(df)
    uncached_second_count, uncached_second_seconds = _timed_count(df)

    cached = df.cache()
    cached_first_count, cached_first_seconds = _timed_count(cached)
    cached_second_count, cached_second_seconds = _timed_count(cached)
    cached.unpersist(blocking=True)

    counts_match = (
        uncached_first_count == uncached_second_count
        == cached_first_count == cached_second_count
    )
    if not counts_match:
        raise RuntimeError("Caching benchmark record counts do not reconcile.")

    result = {
        "experiment": "dataframe_cache_benchmark",
        "source_table": "fact_purchase_orders",
        "record_count": cached_first_count,
        "uncached_first_action_seconds": uncached_first_seconds,
        "uncached_second_action_seconds": uncached_second_seconds,
        "cached_first_action_seconds": cached_first_seconds,
        "cached_second_action_seconds": cached_second_seconds,
        "record_counts_reconciled": counts_match,
        "interpretation": (
            "Compare timings as an experiment, not a guaranteed speedup. "
            "Local runtime, filesystem cache and dataset size affect results."
        )
    }
    print("\nCACHING BENCHMARK")
    for key, value in result.items():
        print(f"{key}: {value}")
    return result
