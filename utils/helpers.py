"""Common helper utilities."""


def print_section(title, char="=", width=70):
    print(f"\n{char * width}")
    print(f"  {title}")
    print(f"{char * width}")


def get_table_stats(spark, table_path):
    """Return row count and physical size of a Delta table."""
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{table_path}`").collect()[0]
    return {
        "numFiles": detail.numFiles,
        "sizeInBytes": detail.sizeInBytes,
        "numRecords": detail.numRecords if 'numRecords' in detail else None,
    }


def check_null_rate(df, column):
    """Return null rate (0-1) for a column."""
    total = df.count()
    null_count = df.filter(df[column].isNull()).count()
    return null_count / total if total > 0 else 0


def check_top_key_ratio(df, group_col, top_n=5):
    """Return ratio of top-N keys in a group column."""
    total = df.count()
    top_sum = df.groupBy(group_col).count() \
                .orderBy("count", ascending=False) \
                .limit(top_n) \
                .agg({"count": "sum"}) \
                .collect()[0][0]
    return top_sum / total if total > 0 else 0
