"""Task 3.1: ETL cleaning — stg_orders → ods_orders + final dimension tables.

Cleaning rules:
  - order_amount NULL   → 0 (flagged as abnormal)
  - shipping_city NULL  → "未知"
  - payment_method NULL/"" → "未知"
  - created_at future   → order_date 23:59:59
  - Dedup by order_id (keep latest)
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from config.spark_config import get_spark_session
from utils.helpers import print_section

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WAREHOUSE = os.path.join(PROJECT_ROOT, "data", "warehouse")


def build_ods_orders(spark):
    """Clean and transform stg_orders → ods_orders."""
    print_section("ETL: stg_orders → ods_orders")

    orders = spark.read.format("delta").load(os.path.join(WAREHOUSE, "stg_orders"))
    total_raw = orders.count()
    print(f"  Raw rows: {total_raw:,}")

    # 1. Fix NULLs / dirty data
    cleaned = orders.select(
        "order_id",
        "customer_id",
        "product_id",
        "seller_id",
        "category_id",
        F.coalesce(F.col("order_amount"), F.lit(0)).alias("order_amount"),
        F.when(F.col("order_status").isNull(), F.lit("未知"))
         .otherwise(F.col("order_status")).alias("order_status"),
        "order_date",
        F.coalesce(F.col("shipping_city"), F.lit("未知")).alias("shipping_city"),
        F.when(
            (F.col("payment_method").isNull()) | (F.col("payment_method") == ""),
            F.lit("未知")
        ).otherwise(F.col("payment_method")).alias("payment_method"),
        # Fix future created_at → set to order_date 23:59:59
        F.when(
            F.col("created_at") > F.lit("2026-01-01"),
            F.to_timestamp(F.concat(
                F.col("order_date").cast("string"),
                F.lit(" 23:59:59"),
            ))
        ).otherwise(F.col("created_at")).alias("created_at"),
    )

    # 2. Dedup by order_id (keep latest by created_at)
    w = Window.partitionBy("order_id").orderBy(F.desc("created_at"))
    deduped = cleaned.withColumn("_rn", F.row_number().over(w)) \
                     .filter(F.col("_rn") == 1) \
                     .drop("_rn")

    total_clean = deduped.count()
    dupes_removed = total_raw - total_clean
    print(f"  Clean rows: {total_clean:,} (duplicates removed: {dupes_removed})")

    # Write ODS
    out_path = os.path.join(WAREHOUSE, "ods_orders")
    deduped.write.mode("overwrite").format("delta").save(out_path)
    print(f"  Written to ods_orders")

    return out_path


def copy_dimension_tables(spark):
    """Dimension tables were already clean; use them as-is."""
    print_section("Dimension Tables")
    for tbl in ["dim_category", "dim_date", "dim_seller", "dim_product", "dim_customer"]:
        df = spark.read.format("delta").load(os.path.join(WAREHOUSE, tbl))
        cnt = df.count()
        print(f"  {tbl}: {cnt:,} rows")


def verify_ods(spark):
    """Verify ODS data quality."""
    print_section("ODS Quality Verification")

    ods = spark.read.format("delta").load(os.path.join(WAREHOUSE, "ods_orders"))
    total = ods.count()
    print(f"  Total rows: {total:,}")

    # Key columns should have zero NULLs
    checks = [
        ("order_amount", ods.filter(F.col("order_amount").isNull()).count()),
        ("shipping_city", ods.filter(F.col("shipping_city").isNull()).count()),
        ("payment_method", ods.filter(
            (F.col("payment_method").isNull()) | (F.col("payment_method") == "")
        ).count()),
        ("future created_at", ods.filter(F.col("created_at") > F.lit("2026-01-01")).count()),
    ]

    all_pass = True
    for col, null_count in checks:
        status = "PASS" if null_count == 0 else f"FAIL ({null_count} nulls)"
        if null_count > 0:
            all_pass = False
        print(f"  {col}: null/abnormal count={null_count} [{status}]")

    # order_amount should be >= 0
    neg_amount = ods.filter(F.col("order_amount") < 0).count()
    print(f"  order_amount < 0: {neg_amount} [{'PASS' if neg_amount == 0 else 'FAIL'}]")

    if neg_amount > 0:
        all_pass = False

    # Verify dimension table PK uniqueness
    print_section("Dimension PK Uniqueness")
    pk_map = {
        "dim_customer": "customer_id",
        "dim_product": "product_id",
        "dim_seller": "seller_id",
        "dim_category": "category_id",
        "dim_date": "date_id",
    }
    for tbl, pk in pk_map.items():
        df = spark.read.format("delta").load(os.path.join(WAREHOUSE, tbl))
        total_cnt = df.count()
        distinct_cnt = df.select(pk).distinct().count()
        status = "PASS" if total_cnt == distinct_cnt else "FAIL"
        if total_cnt != distinct_cnt:
            all_pass = False
        print(f"  {tbl}.{pk}: total={total_cnt}, distinct={distinct_cnt} [{status}]")

    if all_pass:
        print("\n  *** All ODS quality checks PASSED ***")
    else:
        print("\n  *** Some checks FAILED — review above ***")


def main():
    spark = get_spark_session("Task3.1_ETL")
    print("=== Task 3.1: ETL & Warehouse Build ===\n")

    build_ods_orders(spark)
    copy_dimension_tables(spark)
    verify_ods(spark)

    spark.stop()


if __name__ == "__main__":
    main()
