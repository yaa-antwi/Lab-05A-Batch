"""Test the shared data validation functions with small Spark DataFrames."""

import sys
from pathlib import Path

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
)


sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.spark_session import build_spark_session
from common.validation import (
    count_nulls,
    validate_no_nulls,
    duplicate_key_summary,
    validate_unique_keys,
)


def make_test_df(spark):
    """Create test data containing nulls and duplicate keys."""
    schema = StructType([
        StructField("order_id", StringType(), True),
        StructField("line_no", IntegerType(), True),
        StructField("amount", DoubleType(), True),
    ])

    rows = [
        ("A101", 1, 10.0),
        ("A101", 1, 10.0),
        ("A102", None, 5.0),
        ("A103", 2, None),
    ]

    return spark.createDataFrame(rows, schema)


def make_clean_df(spark):
    """Create test data with complete, unique keys."""
    schema = StructType([
        StructField("order_id", StringType(), True),
        StructField("line_no", IntegerType(), True),
    ])

    rows = [
        ("A101", 1),
        ("A102", 2),
    ]

    return spark.createDataFrame(rows, schema)


def check_count_nulls(df):
    result = count_nulls(df, ["order_id", "line_no", "amount"])

    assert result == {
        "order_id": 0,
        "line_no": 1,
        "amount": 1,
    }

    try:
        count_nulls(df, ["missing_column"])
    except ValueError:
        pass
    else:
        raise AssertionError("Missing columns should raise ValueError")

    print("PASS count_nulls")


def check_validate_no_nulls(spark, df):
    clean_df = make_clean_df(spark)

    validate_no_nulls(
        clean_df,
        ["order_id", "line_no"],
        "clean_orders",
    )

    try:
        validate_no_nulls(df, ["line_no"], "orders")
    except ValueError:
        pass
    else:
        raise AssertionError("Null values should raise ValueError")

    print("PASS validate_no_nulls")


def check_duplicate_key_summary(df):
    result = duplicate_key_summary(df, ["order_id", "line_no"])

    assert result["duplicate_groups"] == 1
    assert result["excess_rows"] == 1

    print("PASS duplicate_key_summary")


def check_validate_unique_keys(spark, df):
    clean_df = make_clean_df(spark)

    result = validate_unique_keys(
        clean_df,
        ["order_id", "line_no"],
        "clean_orders",
    )

    assert result == {
        "null_key_rows": 0,
        "duplicate_groups": 0,
        "excess_rows": 0,
    }

    try:
        validate_unique_keys(
            df,
            ["order_id", "line_no"],
            "orders",
        )
    except ValueError:
        pass
    else:
        raise AssertionError("Invalid keys should raise ValueError")

    print("PASS validate_unique_keys")


def main():
    spark = build_spark_session("test_validation", master="local[1]")

    try:
        df = make_test_df(spark)

        check_count_nulls(df)
        check_validate_no_nulls(spark, df)
        check_duplicate_key_summary(df)
        check_validate_unique_keys(spark, df)

        print("All validation tests passed.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
