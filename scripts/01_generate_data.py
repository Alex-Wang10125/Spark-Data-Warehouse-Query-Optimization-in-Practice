"""Task 2.1: Generate dimension tables for the e-commerce warehouse.

Produces 5 dimension tables in Delta Lake format:
  - dim_category (6 rows)
  - dim_date (1096 rows, 2023-2025)
  - dim_seller (2000 rows)
  - dim_product (100k rows)
  - dim_customer (500k rows)
"""

import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, LongType, StringType, IntegerType,
    DoubleType, DateType
)
from config.spark_config import get_spark_session

WAREHOUSE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "warehouse")
NUM_CUSTOMERS = 500_000
NUM_PRODUCTS = 100_000
NUM_SELLERS = 2_000


def generate_dim_category(spark):
    """6 product categories with skewed distribution hint."""
    print("Generating dim_category (6 rows)...")
    data = [
        (1, "电子产品", "数码电器"),
        (2, "服装", "服饰美妆"),
        (3, "食品", "食品饮料"),
        (4, "家居", "家居生活"),
        (5, "运动户外", "运动健康"),
        (6, "图书", "文化教育"),
    ]
    schema = StructType([
        StructField("category_id", IntegerType(), False),
        StructField("category_name", StringType(), False),
        StructField("parent_category", StringType(), False),
    ])
    df = spark.createDataFrame(data, schema)
    df.write.mode("overwrite").format("delta").save(f"{WAREHOUSE}/dim_category")
    print(f"  dim_category: {df.count()} rows written")
    return df


def generate_dim_date(spark):
    """Calendar dimension 2023-01-01 to 2025-12-31."""
    print("Generating dim_date (1096 rows)...")
    start, end = "2023-01-01", "2025-12-31"
    df = spark.range(
        spark.sql(f"SELECT DATEDIFF('{end}', '{start}') AS n").collect()[0][0] + 1
    ).select(
        F.date_add(F.lit(start), F.col("id").cast("int")).alias("date_id")
    ).select(
        "date_id",
        F.year("date_id").alias("year"),
        F.month("date_id").alias("month"),
        F.dayofmonth("date_id").alias("day"),
        F.weekofyear("date_id").alias("week_of_year"),
        F.dayofweek("date_id").alias("day_of_week"),
        F.date_format("date_id", "yyyyMMdd").cast("int").alias("date_key"),
    )
    df.write.mode("overwrite").format("delta").save(f"{WAREHOUSE}/dim_date")
    print(f"  dim_date: {df.count()} rows written")
    return df


def generate_dim_seller(spark):
    """2,000 sellers with uniform region distribution."""
    print("Generating dim_seller (2000 rows)...")
    regions = ["华东", "华南", "华北", "西南", "西北", "东北"]

    df = spark.range(NUM_SELLERS).select(
        (F.col("id") + 1).alias("seller_id"),
        F.concat(F.lit("seller_"), F.format_string("%04d", F.col("id") + 1)).alias("seller_name"),
        F.element_at(
            F.array([F.lit(r) for r in regions]),
            (F.col("id") % len(regions) + 1).cast("int"),
        ).alias("region"),
        F.round(F.rand(42) * 2.0 + 3.0, 1).alias("rating"),
    )
    df.write.mode("overwrite").format("delta").save(f"{WAREHOUSE}/dim_seller")
    print(f"  dim_seller: {df.count()} rows written")
    return df


def generate_dim_product(spark):
    """100k products with skewed category and brand distribution."""
    print("Generating dim_product (100k rows)...")
    brands = [f"brand_{i:02d}" for i in range(1, 51)]

    # category distribution: 50%, 20%, 15%, 8%, 5%, 2%
    cat_weights = [0.50, 0.20, 0.15, 0.08, 0.05, 0.02]

    # Build category expression
    rand_val = F.rand(100)
    cat_expr = F.when(rand_val < cat_weights[0], 1)
    cumulative = cat_weights[0]
    for i, w in enumerate(cat_weights[1:], start=2):
        cat_expr = cat_expr.when(rand_val < cumulative + w, i)
        cumulative += w

    # Brand with moderate skew (first 10 brands account for ~60%)
    brand_weights = [0.15, 0.12, 0.10, 0.08, 0.06, 0.04, 0.03, 0.02, 0.02, 0.02] + [0.0068] * 40
    rand_brand = F.rand(200)
    brand_expr = F.when(rand_brand < brand_weights[0], brands[0])
    cum_brand = brand_weights[0]
    for i, w in enumerate(brand_weights[1:], start=1):
        brand_expr = brand_expr.when(rand_brand < cum_brand + w, brands[i])
        cum_brand += w

    df = spark.range(NUM_PRODUCTS).select(
        (F.col("id") + 1).alias("product_id"),
        F.concat(F.lit("product_"), F.format_string("%06d", F.col("id") + 1)).alias("product_name"),
        cat_expr.alias("category_id"),
        brand_expr.alias("brand"),
        F.round(F.exp(F.randn(300) * 1.5 + F.lit(5.0)), 2).alias("unit_price"),
    )
    df.write.mode("overwrite").format("delta").save(f"{WAREHOUSE}/dim_product")
    print(f"  dim_product: {df.count()} rows written")
    return df


def generate_dim_customer(spark):
    """500k customers with skewed VIP level and city distribution."""
    print("Generating dim_customer (500k rows)...")
    vip_levels = ["普通", "银卡", "金卡", "钻卡"]
    vip_weights = [0.70, 0.20, 0.08, 0.02]

    cities = ["北京", "上海", "广州", "深圳", "杭州", "成都", "武汉", "南京",
              "重庆", "西安", "苏州", "天津", "长沙", "郑州", "东莞", "青岛"]

    rand_vip = F.rand(400)
    vip_expr = F.when(rand_vip < vip_weights[0], vip_levels[0])
    cum_vip = vip_weights[0]
    for i, w in enumerate(vip_weights[1:], start=1):
        vip_expr = vip_expr.when(rand_vip < cum_vip + w, vip_levels[i])
        cum_vip += w

    # City: top 4 cities account for ~50%
    city_weights = [0.15, 0.14, 0.12, 0.10] + [0.03] * (len(cities) - 5) + [0.04]
    rand_city = F.rand(500)
    city_expr = F.when(rand_city < city_weights[0], cities[0])
    cum_city = city_weights[0]
    for i, w in enumerate(city_weights[1:], start=1):
        city_expr = city_expr.when(rand_city < cum_city + w, cities[i])
        cum_city += w

    df = spark.range(NUM_CUSTOMERS).select(
        (F.col("id") + 1).alias("customer_id"),
        F.concat(F.lit("customer_"), F.format_string("%07d", F.col("id") + 1)).alias("customer_name"),
        vip_expr.alias("vip_level"),
        city_expr.alias("city"),
        F.date_add(F.lit("2020-01-01"), (F.rand(600) * 2191).cast("int")).alias("register_date"),
    )
    df.write.mode("overwrite").format("delta").save(f"{WAREHOUSE}/dim_customer")
    print(f"  dim_customer: {df.count()} rows written")
    return df


def main():
    spark = get_spark_session("Task2.1_DimTables")
    print("=== Task 2.1: Generating Dimension Tables ===\n")

    generate_dim_category(spark)
    generate_dim_date(spark)
    generate_dim_seller(spark)
    generate_dim_product(spark)
    generate_dim_customer(spark)

    print("\n=== All dimension tables generated ===")

    # Verification
    tables = ["dim_category", "dim_date", "dim_seller", "dim_product", "dim_customer"]
    expected = [6, 1096, 2000, 100000, 500000]
    for tbl, exp in zip(tables, expected):
        cnt = spark.read.format("delta").load(f"{WAREHOUSE}/{tbl}").count()
        status = "PASS" if cnt == exp else f"FAIL (expected {exp})"
        print(f"  {tbl}: {cnt} rows [{status}]")

    spark.stop()


if __name__ == "__main__":
    main()
