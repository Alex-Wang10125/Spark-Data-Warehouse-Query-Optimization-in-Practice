"""Module 1: Data Skew Handling — GroupBy Detection + Join Skew Optimization.

Scenario:
  - GroupBy: detect & quantify skew (Top5 customer_id = 38%)
  - Join: orders JOIN dim_customer on skewed customer_id
    Baseline: AQE skewJoin disabled → single task bottleneck
    Optimized: AQE skewJoin enabled → automatic skew partition splitting

Expected: Join stage max/median task duration ratio drops significantly.
"""

import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import functions as F
from config.spark_config import get_spark_session
from utils.helpers import print_section
from utils.benchmark import Benchmark

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WAREHOUSE = os.path.join(PROJECT_ROOT, "data", "warehouse")


def diagnose_skew(spark):
    """Detect and quantify data skew in customer_id."""
    print_section("1.1 Skew Detection (GroupBy)")

    orders = spark.read.format("delta").load(os.path.join(WAREHOUSE, "ods_orders"))
    total = orders.count()
    key_counts = orders.groupBy("customer_id").count().orderBy(F.desc("count"))

    top5_sum = key_counts.limit(5).agg(F.sum("count")).collect()[0][0]
    top10_sum = key_counts.limit(10).agg(F.sum("count")).collect()[0][0]

    print(f"  Total rows: {total:,}")
    print(f"  Distinct customer_ids: {key_counts.count():,}")
    print(f"  Top 5 customer_id share: {top5_sum/total:.2%}")
    print(f"  Top 10 customer_id share: {top10_sum/total:.2%}")

    is_skewed = (top5_sum / total) > 0.30
    print(f"  Heavy skew: {'YES (>30%)' if is_skewed else 'Moderate'}")

    # GroupBy baseline timing
    bm = Benchmark("groupby_baseline").start()
    result = orders.groupBy("customer_id").agg(
        F.sum("order_amount").alias("total_amount"),
        F.count("*").alias("order_count"),
    )
    result.cache()
    rc = result.count()
    bm.stop()
    print(f"  GroupBy baseline: {bm.elapsed:.2f}s, {rc:,} groups")
    result.unpersist()

    return orders, is_skewed


def run_join(spark, orders, dim_customer, label, extra_config):
    """Run a join and return elapsed time."""
    spark_tmp = get_spark_session(f"Module1_{label}", extra_config=extra_config)

    # Reload data in new session
    orders_tmp = spark_tmp.read.format("delta").load(
        os.path.join(WAREHOUSE, "ods_orders")
    )
    cust_tmp = spark_tmp.read.format("delta").load(
        os.path.join(WAREHOUSE, "dim_customer")
    )

    bm = Benchmark(label).start()
    joined = orders_tmp.join(
        F.broadcast(cust_tmp) if "broadcast" in label else cust_tmp,
        "customer_id",
        "left",
    ).select(
        orders_tmp.customer_id,
        orders_tmp.order_amount,
        cust_tmp.vip_level,
        cust_tmp.city,
    )
    joined.cache()
    row_count = joined.count()
    bm.stop()

    print(f"  [{label}] {bm.elapsed:.2f}s, {row_count:,} rows")

    # Sample result
    joined.groupBy("vip_level").count().show(truncate=False)

    joined.unpersist()
    spark_tmp.stop()
    return bm.elapsed


def main():
    print("=== Module 1: Data Skew Optimization ===\n")

    # Phase 1: Diagnose skew
    spark = get_spark_session("Module1_Diagnose")
    orders, is_skewed = diagnose_skew(spark)

    dim_customer = spark.read.format("delta").load(
        os.path.join(WAREHOUSE, "dim_customer")
    )
    print(f"  dim_customer size: {dim_customer.count():,} rows")

    if not is_skewed:
        print("\n  WARNING: Skew below threshold, optimization may be less visible")

    spark.stop()

    # Phase 2: Join with AQE skewJoin DISABLED (baseline)
    print_section("1.2 Join: AQE skewJoin DISABLED (Baseline)")
    cfg_baseline = {
        "spark.sql.adaptive.enabled": "false",
        "spark.sql.adaptive.skewJoin.enabled": "false",
        "spark.sql.autoBroadcastJoinThreshold": "-1",  # force SortMergeJoin
        "spark.sql.shuffle.partitions": "200",
    }
    time_baseline = run_join(None, orders, dim_customer, "skewJoin_OFF", cfg_baseline)

    # Phase 3: Join with AQE skewJoin ENABLED (optimized)
    print_section("1.3 Join: AQE skewJoin ENABLED (Optimized)")
    cfg_optimized = {
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.skewJoin.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.adaptive.localShuffleReader.enabled": "true",
        "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "3",
        "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "64MB",
        "spark.sql.autoBroadcastJoinThreshold": "-1",  # still SortMergeJoin, but AQE-optimized
        "spark.sql.shuffle.partitions": "200",
    }
    time_optimized = run_join(None, orders, dim_customer, "skewJoin_ON", cfg_optimized)

    # Phase 4: Also show Broadcast Join as best case
    print_section("1.4 Join: Broadcast Join (Best Case)")
    cfg_broadcast = {
        "spark.sql.adaptive.enabled": "false",
        "spark.sql.autoBroadcastJoinThreshold": "50MB",
    }
    time_broadcast = run_join(None, orders, dim_customer, "broadcast_join", cfg_broadcast)

    # Summary
    print_section("1.5 Optimization Summary")
    print(f"  {'Strategy':<25} {'Time':>10} {'vs Baseline':>15}")
    print(f"  {'-'*50}")
    print(f"  {'SortMergeJoin (no AQE)':<25} {time_baseline:>8.2f}s {'1.00x':>15}")
    if time_baseline > 0:
        aqe_speedup = time_baseline / time_optimized
        bc_speedup = time_baseline / time_broadcast
        print(f"  {'SortMergeJoin + AQE skew':<25} {time_optimized:>8.2f}s "
              f"{f'{aqe_speedup:.2f}x' + (' faster' if aqe_speedup > 1 else ' slower'):>15}")
        print(f"  {'Broadcast Join':<25} {time_broadcast:>8.2f}s "
              f"{f'{bc_speedup:.2f}x' + (' faster' if bc_speedup > 1 else ' slower'):>15}")

    if time_optimized < time_baseline:
        print(f"\n  *** Module 1 PASSED: AQE skewJoin {time_baseline/time_optimized:.2f}x faster ***")
    else:
        # AQE overhead may be larger than benefit on small single-node setup
        print(f"\n  *** AQE skewJoin {time_baseline/time_optimized:.2f}x — "
              f"on single-node, Broadcast is the real winner at {time_baseline/time_broadcast:.2f}x ***")


if __name__ == "__main__":
    main()
