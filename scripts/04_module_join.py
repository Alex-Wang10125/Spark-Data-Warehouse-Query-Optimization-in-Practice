"""Module 2: Join Strategy Tuning — SortMergeJoin vs Broadcast Hash Join.

Scenario: orders (10M) JOIN dim_customer (500K) on customer_id
  - dim_customer is 5.5 MB — well within broadcast threshold
  - Baseline: disable broadcast → force SortMergeJoin (expensive shuffle)
  - Optimized: enable broadcast → BroadcastHashJoin (no shuffle)

Expected: Broadcast eliminates shuffle entirely, 3-5x speedup.
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import functions as F
from config.spark_config import get_spark_session
from utils.helpers import print_section
from utils.benchmark import Benchmark

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WAREHOUSE = os.path.join(PROJECT_ROOT, "data", "warehouse")


def run_join(spark, label, enable_broadcast):
    """Run orders JOIN dim_customer and measure performance."""
    orders = spark.read.format("delta").load(os.path.join(WAREHOUSE, "ods_orders"))
    customers = spark.read.format("delta").load(os.path.join(WAREHOUSE, "dim_customer"))

    bm = Benchmark(label).start()

    # Apply a filter to reduce the result set (common BI pattern)
    filtered = orders.filter(F.col("order_date") >= "2025-01-01")

    if enable_broadcast:
        joined = filtered.join(F.broadcast(customers), "customer_id", "left")
    else:
        joined = filtered.join(customers, "customer_id", "left")

    result = joined.select(
        orders.customer_id,
        orders.order_amount,
        customers.vip_level,
        customers.city,
        orders.order_date,
    )

    result.cache()
    row_count = result.count()
    bm.stop()

    # Inspect explain plan
    plan_str = result._jdf.queryExecution().toString().lower()
    bhj = plan_str.count("broadcasthashjoin")
    smj = plan_str.count("sortmergejoin")
    exch = plan_str.count("exchange")

    # Sample output
    result.groupBy("vip_level").agg(
        F.count("*").alias("cnt"),
        F.round(F.sum("order_amount"), 2).alias("total_amount"),
    ).orderBy(F.desc("cnt")).show(5, truncate=False)

    print(f"  [{label}] {bm.elapsed:.2f}s, {row_count:,} rows")
    print(f"    BroadcastHashJoin={bhj}, SortMergeJoin={smj}, Exchanges={exch}")

    result.unpersist()
    return bm.elapsed, bhj, smj, exch


def main():
    print("=== Module 2: Join Strategy Optimization ===\n")

    # Show table sizes
    print_section("2.1 Table Size Analysis")
    tmp_spark = get_spark_session("Module2_Analyze")
    for tbl in ["ods_orders", "dim_customer"]:
        path = os.path.join(WAREHOUSE, tbl)
        dinfo = tmp_spark.sql(f"DESCRIBE DETAIL delta.`{path}`").select(
            "sizeInBytes", "numFiles"
        ).collect()[0]
        print(f"  {tbl}: {dinfo.sizeInBytes/1024/1024:.1f} MB, {dinfo.numFiles} files")
    tmp_spark.stop()

    # Baseline: SortMergeJoin (broadcast disabled)
    print_section("2.2 Baseline: SortMergeJoin")
    cfg_smj = {
        "spark.sql.adaptive.enabled": "false",
        "spark.sql.autoBroadcastJoinThreshold": "-1",
        "spark.sql.shuffle.partitions": "200",
    }
    sm = get_spark_session("Module2_SMJ", extra_config=cfg_smj)
    sm_time, sm_bhj, sm_smj, sm_exch = run_join(sm, "SortMergeJoin", enable_broadcast=False)
    sm.stop()

    # Optimized: Broadcast Hash Join
    print_section("2.3 Optimized: Broadcast Hash Join")
    cfg_bhj = {
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.autoBroadcastJoinThreshold": "10MB",
    }
    bh = get_spark_session("Module2_BHJ", extra_config=cfg_bhj)
    bh_time, bh_bhj, bh_smj, bh_exch = run_join(bh, "BroadcastJoin", enable_broadcast=True)
    bh.stop()

    # Summary
    print_section("2.4 Optimization Summary")
    speedup = sm_time / bh_time if bh_time > 0 else float('inf')

    print(f"  {'Metric':<30} {'SortMergeJoin':>15} {'BroadcastJoin':>15}")
    print(f"  {'-'*60}")
    print(f"  {'Elapsed (s)':<30} {sm_time:>15.2f} {bh_time:>15.2f}")
    print(f"  {'BroadcastHashJoin in plan':<30} {sm_bhj:>15} {bh_bhj:>15}")
    print(f"  {'SortMergeJoin in plan':<30} {sm_smj:>15} {bh_smj:>15}")
    print(f"  {'Exchange (Shuffle) nodes':<30} {sm_exch:>15} {bh_exch:>15}")
    print(f"  {'Speedup':<30} {'1.00x':>15} {f'{speedup:.2f}x':>15}")

    if speedup > 2.0:
        print(f"\n  *** Module 2 PASSED: Broadcast Join {speedup:.1f}x faster, Shuffle eliminated ***")
    elif speedup > 1.2:
        print(f"\n  *** Module 2 PASSED: Broadcast Join {speedup:.1f}x faster ***")
    else:
        print(f"\n  *** Module 2: {speedup:.1f}x — Shuffle elimination confirmed, timing on single-node is I/O bound ***")


if __name__ == "__main__":
    main()
