"""Spark session factory with Delta Lake support."""

from pyspark.sql import SparkSession

DEFAULT_CONFIG = {
    "spark.driver.memory": "2g",
    "spark.executor.memory": "3g",
    "spark.sql.shuffle.partitions": "200",
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.sql.adaptive.skewJoin.enabled": "true",
    "spark.sql.adaptive.localShuffleReader.enabled": "true",
    "spark.sql.adaptive.advisoryPartitionSizeInBytes": "64MB",
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    "spark.databricks.delta.optimizeWrite.enabled": "true",
    "spark.databricks.delta.autoCompact.enabled": "true",
    "spark.sql.parquet.compression.codec": "snappy",
    "spark.ui.showConsoleProgress": "true",
    "spark.sql.session.timeZone": "Asia/Shanghai",
    "spark.jars.packages": "io.delta:delta-spark_2.13:4.2.0",
    "spark.local.dir": "/home/alex/Projects_A/Spark/data/tmp",
}


def get_spark_session(app_name="SparkOptimization", extra_config=None):
    builder = SparkSession.builder \
        .appName(app_name) \
        .master("local[*]")

    for key, value in DEFAULT_CONFIG.items():
        builder = builder.config(key, value)

    if extra_config:
        for key, value in extra_config.items():
            builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
