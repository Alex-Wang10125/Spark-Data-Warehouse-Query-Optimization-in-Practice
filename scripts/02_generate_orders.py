"""Task 2.2: Generate 20M-row orders fact table with built-in data problems.

Pure-Spark implementation — no numpy join needed.
customer_id skew achieved via pow(rand(), 12) power-law transformation.
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import functions as F
from config.spark_config import get_spark_session

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WAREHOUSE = os.path.join(PROJECT_ROOT, "data", "warehouse")

TOTAL_ROWS = 10_000_000
NUM_CUSTOMERS = 500_000

CITIES = ["北京", "上海", "广州", "深圳", "杭州", "成都", "武汉", "南京",
          "重庆", "西安", "苏州", "天津", "长沙", "郑州", "东莞", "青岛",
          "合肥", "福州", "厦门", "昆明"]

ORDER_STATUSES = ["已完成", "待支付", "已取消", "配送中", "退款中"]
STATUS_CUMULATIVE = [0.70, 0.82, 0.90, 0.96, 1.00]

# category_id weights: 电子产品 50%, 服装 20%, 食品 15%, 家居 8%, 运动 5%, 图书 2%
CAT_CUMULATIVE = [0.50, 0.70, 0.85, 0.93, 0.98, 1.00]

# city weights (for non-NULL cities): top 3 = 50%
CITY_CUMULATIVE = [0.18, 0.35, 0.50, 0.62, 0.71, 0.77, 0.82, 0.86,
                   0.89, 0.92, 0.94, 0.96, 0.97, 0.98, 0.99, 0.995,
                   0.998, 0.999, 0.9995, 1.0]


def _cumulative_when(rand_col, cumulative, values):
    """Build a F.when() cascade for weighted random assignment.
    rand_col must be an existing DataFrame column, NOT a raw F.rand() call.
    """
    expr = F.when(rand_col < cumulative[0], F.lit(values[0]))
    for i in range(1, len(cumulative)):
        expr = expr.when(rand_col < cumulative[i], F.lit(values[i]))
    return expr


def generate_orders(spark):
    """Generate 10M-row orders table with pure Spark transformations."""
    print(f"Generating stg_orders ({TOTAL_ROWS:,} rows)...")

    # Build random values ONCE per row via withColumn, then use column references.
    # This prevents Catalyst from generating independent rand() nodes in when chains.
    orders = spark.range(TOTAL_ROWS).withColumn(
        "r_skew", F.rand(99)
    ).withColumn(
        "r_prod", F.rand(1)
    ).withColumn(
        "r_seller", F.rand(2)
    ).withColumn(
        "r_cat", F.rand(3)
    ).withColumn(
        "r_amt_ln", F.randn(4)
    ).withColumn(
        "r_amt_null", F.rand(5)
    ).withColumn(
        "r_status", F.rand(6)
    ).withColumn(
        "r_date", F.rand(7)
    ).withColumn(
        "r_city_null", F.rand(8)
    ).withColumn(
        "r_city_val", F.rand(9)
    ).withColumn(
        "r_pm", F.rand(10)
    ).withColumn(
        "r_ts_offset", F.rand(11)
    ).withColumn(
        "r_future", F.rand(12)
    ).withColumn(
        "r_future_offset", F.rand(13)
    )

    # Step 1: select columns that don't have cross-dependencies
    orders = orders.select(
        F.concat(
            F.lit("ORD"),
            F.date_format(F.current_date(), "yyyyMMdd"),
            F.lit("-"),
            F.lpad(F.col("id").cast("string"), 8, "0"),
        ).alias("order_id"),
        F.floor(F.pow(F.col("r_skew"), 12) * NUM_CUSTOMERS + 1).cast("bigint").alias("customer_id"),
        F.floor(F.col("r_prod") * 100_000 + 1).cast("bigint").alias("product_id"),
        F.floor(F.col("r_seller") * 2_000 + 1).cast("bigint").alias("seller_id"),
        _cumulative_when(F.col("r_cat"), CAT_CUMULATIVE, [1, 2, 3, 4, 5, 6]).alias("category_id"),
        F.when(F.col("r_amt_null") < 0.05, F.lit(None))
         .otherwise(F.round(F.exp(F.col("r_amt_ln") * 1.2 + F.lit(4.5)), 2)).alias("order_amount"),
        _cumulative_when(F.col("r_status"), STATUS_CUMULATIVE, ORDER_STATUSES).alias("order_status"),
        F.date_add(F.lit("2023-01-01"), F.floor(F.col("r_date") * 1095).cast("int")).alias("order_date"),
        F.when(F.col("r_city_null") < 0.15, F.lit(None))
         .otherwise(_cumulative_when(F.col("r_city_val"), CITY_CUMULATIVE, CITIES)).alias("shipping_city"),
        F.when(F.col("r_pm") < 0.30, F.lit("微信支付"))
         .when(F.col("r_pm") < 0.55, F.lit("支付宝"))
         .when(F.col("r_pm") < 0.75, F.lit("银行卡"))
         .when(F.col("r_pm") < 0.90, F.lit("信用卡"))
         .when(F.col("r_pm") < 0.95, F.lit("货到付款"))
         .when(F.col("r_pm") < 0.98, F.lit(""))
         .otherwise(F.lit(None)).alias("payment_method"),
        F.col("r_future"),
        F.col("r_future_offset"),
        F.col("r_ts_offset"),
    )

    # Step 2: add created_at (depends on order_date from step 1)
    orders = orders.select(
        "*",
        F.when(
            F.col("r_future") < 0.01,
            F.to_timestamp(F.lit("2027-01-01 00:00:00")) +
            F.expr("INTERVAL 1 SECOND") * F.floor(F.col("r_future_offset") * 86400 * 365).cast("int")
        ).otherwise(
            F.to_timestamp(F.col("order_date")) +
            F.expr("INTERVAL 1 SECOND") * F.floor(F.col("r_ts_offset") * 86400).cast("int")
        ).alias("created_at"),
    ).drop("r_future", "r_future_offset", "r_ts_offset")

    # Write Delta — coalesce to control output files and reduce shuffle pressure
    out_path = os.path.join(WAREHOUSE, "stg_orders")
    orders.coalesce(50).write.mode("overwrite").format("delta").save(out_path)
    print(f"  Written to {out_path}")

    return out_path


def verify(spark, table_path):
    """Validate the generated data against PRD specifications."""
    print("\n=== Verification ===")
    orders = spark.read.format("delta").load(table_path)
    orders.cache()

    total = orders.count()
    print(f"  Total rows: {total:,} [{'PASS' if total == TOTAL_ROWS else 'FAIL'}]")

    # Null rates
    null_amount = orders.filter(F.col("order_amount").isNull()).count() / total
    null_city = orders.filter(F.col("shipping_city").isNull()).count() / total
    dirty_pm = orders.filter(
        (F.col("payment_method").isNull()) | (F.col("payment_method") == "")
    ).count() / total
    future_ts = orders.filter(F.col("created_at") > F.lit("2026-01-01")).count() / total

    print(f"  order_amount NULL:   {null_amount:.2%} [{'PASS' if 0.03 < null_amount < 0.07 else 'WARN'}]")
    print(f"  shipping_city NULL:  {null_city:.2%} [{'PASS' if 0.12 < null_city < 0.18 else 'WARN'}]")
    print(f"  payment_method dirty:{dirty_pm:.2%} [{'PASS' if 0.03 < dirty_pm < 0.07 else 'WARN'}]")
    print(f"  future timestamps:   {future_ts:.2%} [{'PASS' if 0.005 < future_ts < 0.015 else 'WARN'}]")

    # Customer ID skew
    top5_ratio = orders.groupBy("customer_id").count() \
                       .orderBy(F.desc("count")).limit(5) \
                       .agg(F.sum("count")).collect()[0][0] / total
    print(f"  customer_id Top 5:   {top5_ratio:.2%} [{'PASS' if top5_ratio > 0.35 else 'WARN, expected >35%'}]")

    # Category skew
    cat_dist = orders.groupBy("category_id").count().orderBy("category_id").collect()
    print(f"  category distribution: {[(r[0], f'{r[1]/total:.1%}') for r in cat_dist]}")

    orders.unpersist()


def main():
    extra_config = {
        "spark.databricks.delta.optimizeWrite.enabled": "false",
        "spark.databricks.delta.autoCompact.enabled": "false",
        "spark.sql.shuffle.partitions": "400",
    }
    spark = get_spark_session("Task2.2_OrdersGen", extra_config=extra_config)
    print("=== Task 2.2: Generating Orders Fact Table ===\n")

    table_path = generate_orders(spark)
    verify(spark, table_path)

    # Show file stats
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{table_path}`").select(
        "numFiles", "sizeInBytes"
    ).collect()[0]
    print(f"\n  Files: {detail.numFiles}, "
          f"Size: {detail.sizeInBytes / 1024 / 1024:.1f} MB, "
          f"Avg file: {detail.sizeInBytes / detail.numFiles / 1024:.1f} KB")

    spark.stop()


if __name__ == "__main__":
    main()
