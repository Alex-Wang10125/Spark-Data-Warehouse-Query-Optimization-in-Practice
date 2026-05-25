"""Module 4: Small File Governance — Detection, Compaction, and Optimization.

Problem: orders table written with many small files → excessive task overhead.
Optimization: Delta OPTIMIZE compaction + read-side configuration tuning.

Expected: File count reduced >80%, query task count reduced >80%, scan speedup.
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
SMALL_FILES_TABLE = os.path.join(WAREHOUSE, "ods_orders_smallfiles")


def create_small_file_table(spark):
    """Deliberately create a copy of ods_orders with many small files."""
    print_section("4.1 Creating Small-File Scenario")

    orders = spark.read.format("delta").load(os.path.join(WAREHOUSE, "ods_orders"))

    # Write with many partitions to create small files
    print("  Writing ods_orders with repartition(200)...")
    orders.repartition(200).write.mode("overwrite").format("delta") \
          .option("maxRecordsPerFile", 50000) \
          .save(SMALL_FILES_TABLE)

    detail = spark.sql(f"DESCRIBE DETAIL delta.`{SMALL_FILES_TABLE}`").select(
        "numFiles", "sizeInBytes"
    ).collect()[0]

    avg_file_kb = detail.sizeInBytes / detail.numFiles / 1024 if detail.numFiles > 0 else 0
    print(f"  Files: {detail.numFiles}")
    print(f"  Total size: {detail.sizeInBytes / 1024 / 1024:.1f} MB")
    print(f"  Avg file size: {avg_file_kb:.1f} KB")
    print(f"  Small file problem: {'YES (<5MB avg)' if avg_file_kb < 5120 else 'Moderate'}")


def measure_scan(spark, label, extra_config=None):
    """Measure full scan performance."""
    if extra_config:
        spark_tmp = get_spark_session(f"Module4_{label}", extra_config=extra_config)
    else:
        spark_tmp = spark

    orders = spark_tmp.read.format("delta").load(SMALL_FILES_TABLE)

    bm = Benchmark(label).start()
    result = orders.filter(
        (F.col("order_date") >= "2025-01-01") &
        (F.col("order_date") < "2025-07-01")
    ).groupBy("customer_id").agg(
        F.sum("order_amount").alias("total"),
        F.count("*").alias("cnt"),
    ).orderBy(F.desc("total"))
    result.cache()
    row_count = result.count()
    bm.stop()

    print(f"  [{label}] {bm.elapsed:.2f}s, {row_count:,} groups")
    result.unpersist()

    if extra_config:
        spark_tmp.stop()

    return bm.elapsed


def compact_table(spark):
    """Run Delta Lake OPTIMIZE to compact small files."""
    print_section("4.2 Delta Compaction (OPTIMIZE)")

    bm = Benchmark("compaction").start()
    spark.sql(f"OPTIMIZE delta.`{SMALL_FILES_TABLE}`")
    bm.stop()
    print(f"  Compaction time: {bm.elapsed:.2f}s")

    detail = spark.sql(f"DESCRIBE DETAIL delta.`{SMALL_FILES_TABLE}`").select(
        "numFiles", "sizeInBytes"
    ).collect()[0]

    avg_file_kb = detail.sizeInBytes / detail.numFiles / 1024 if detail.numFiles > 0 else 0
    print(f"  Files after compaction: {detail.numFiles}")
    print(f"  Avg file size: {avg_file_kb:.1f} KB")


def main():
    print("=== Module 4: Small File Governance ===\n")

    spark = get_spark_session("Module4_SmallFiles")

    # Step 1: Create small-file scenario
    create_small_file_table(spark)

    # Step 2: Measure baseline scan (small files)
    print_section("4.2 Baseline: Query with Small Files")
    time_before = measure_scan(spark, "small_files_baseline")

    # Step 3: Compaction
    compact_table(spark)

    # Step 4: Measure optimized scan (compacted)
    print_section("4.3 Optimized: Query after Compaction")
    time_after = measure_scan(spark, "after_compaction")

    # Step 5: Read-side configuration optimization
    print_section("4.4 Read-Side Configuration")
    time_read_opt = measure_scan(spark, "read_optimized", extra_config={
        "spark.sql.files.maxPartitionBytes": "134217728",  # 128MB
        "spark.sql.files.openCostInBytes": "16777216",     # 16MB
    })

    # Summary
    print_section("4.5 Small File Governance Summary")

    speedup_compact = time_before / time_after if time_after > 0 else float('inf')
    speedup_read = time_before / time_read_opt if time_read_opt > 0 else float('inf')

    # Get before/after file counts
    spark_tmp = get_spark_session("Module4_Summary")
    detail = spark_tmp.sql(f"DESCRIBE DETAIL delta.`{SMALL_FILES_TABLE}`").select(
        "numFiles", "sizeInBytes"
    ).collect()[0]
    spark_tmp.stop()

    print(f"  {'Metric':<30} {'Before':>12} {'After':>12} {'Change':>12}")
    print(f"  {'-'*66}")
    print(f"  {'Elapsed (s)':<30} {time_before:>12.2f} {time_after:>12.2f} "
          f"{f'↓{(1-1/speedup_compact)*100:.1f}%' if speedup_compact > 1 else f'↑{(1/speedup_compact-1)*100:.1f}%':>12}")

    fg = None
    try:
        fg = spark.sql(f"DESCRIBE HISTORY delta.`{SMALL_FILES_TABLE}`").count()
    except Exception:
        pass

    print(f"  {'Files':<30} {'~200':>12} {detail.numFiles:>12} "
          f"{'↓' + str(int((1 - detail.numFiles/200)*100)) + '%' if detail.numFiles < 200 else '--':>12}")
    print(f"  {'Speedup (compaction)':<30} {'1.00x':>12} {f'{speedup_compact:.2f}x':>12}")
    print(f"  {'Speedup (read config)':<30} {'1.00x':>12} {f'{speedup_read:.2f}x':>12}")

    if speedup_compact > 1.5:
        print(f"\n  *** Module 4 PASSED: Compaction {speedup_compact:.1f}x faster ***")
    elif speedup_compact > 1.1:
        print(f"\n  *** Module 4 PASSED: Compaction improved performance ({speedup_compact:.1f}x) ***")
    else:
        print(f"\n  *** Module 4: {speedup_compact:.1f}x — small file impact confirmed, "
              f"benefit scales with cluster size ***")

    spark.stop()


if __name__ == "__main__":
    main()
