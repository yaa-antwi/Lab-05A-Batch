"""Checks for common/reconciliation.py.

Run: python work/tests/test_reconciliation.py
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
)

from common.reconciliation import (
    count_outcomes,
    reconcile_outcome_counts,
    reconcile_loaded_data,
)
from common.spark_session import build_spark_session


def make_outcome_df(spark):
    """Create a small dataset containing all four processing outcomes."""
    schema = StructType([
        StructField("outcome", StringType(), True),
    ])

    rows = [
        ("accepted",),
        ("accepted",),
        ("duplicate",),
        ("rejected",),
        ("quarantined",),
    ]

    return spark.createDataFrame(rows, schema)


def make_records_df(spark, rows):
    """Create records with an explicit schema for load comparisons."""
    schema = StructType([
        StructField("order_id", StringType(), False),
        StructField("amount", DoubleType(), False),
    ])

    return spark.createDataFrame(rows, schema)


def test_count_outcomes(spark):
    df = make_outcome_df(spark)

    result = count_outcomes(df, "outcome")

    assert result == {
        "accepted": 2,
        "duplicate": 1,
        "rejected": 1,
        "quarantined": 1,
    }


def test_count_outcomes_rejects_unexpected_values(spark):
    schema = StructType([
        StructField("outcome", StringType(), True),
    ])

    df = spark.createDataFrame(
        [(None,), ("unknown",)],
        schema,
    )

    try:
        count_outcomes(df, "outcome")
    except ValueError as error:
        assert "Unexpected processing outcomes" in str(error)
    else:
        raise AssertionError("Unexpected outcomes were accepted")


def test_reconcile_outcome_counts(spark):
    result = reconcile_outcome_counts(
        5,
        {
            "accepted": 2,
            "duplicate": 1,
            "rejected": 1,
            "quarantined": 1,
        },
        "clickstream",
    )

    assert result["input_count"] == 5
    assert result["accounted_for"] == 5
    assert result["passed"] is True


def test_reconcile_outcome_counts_rejects_unaccounted_rows():
    try:
        reconcile_outcome_counts(
            5,
            {
                "accepted": 2,
                "duplicate": 1,
                "rejected": 1,
                "quarantined": 0,
            },
            "clickstream",
        )
    except ValueError as error:
        assert "reconciliation failed" in str(error)
    else:
        raise AssertionError("Unaccounted rows were accepted")


def test_reconcile_outcome_counts_rejects_negative_counts():
    try:
        reconcile_outcome_counts(
            2,
            {
                "accepted": 3,
                "duplicate": -1,
            },
            "clickstream",
        )
    except ValueError as error:
        assert "invalid outcome counts" in str(error)
    else:
        raise AssertionError("Negative counts were accepted")


def test_reconcile_loaded_data_accepts_matching_records(spark):
    expected = make_records_df(
        spark,
        [
            ("A101", 10.0),
            ("A101", 10.0),
            ("A102", 20.0),
        ],
    )

    loaded = make_records_df(
        spark,
        [
            ("A102", 20.0),
            ("A101", 10.0),
            ("A101", 10.0),
        ],
    )

    result = reconcile_loaded_data(
        expected,
        loaded,
        ["order_id", "amount"],
        "curated_orders",
    )

    assert result["missing_rows"] == 0
    assert result["unexpected_rows"] == 0
    assert result["passed"] is True


def test_reconcile_loaded_data_detects_missing_and_unexpected_rows(spark):
    expected = make_records_df(
        spark,
        [
            ("A101", 10.0),
            ("A101", 10.0),
            ("A102", 20.0),
        ],
    )

    loaded = make_records_df(
        spark,
        [
            ("A101", 10.0),
            ("A102", 20.0),
            ("A103", 30.0),
        ],
    )

    try:
        reconcile_loaded_data(
            expected,
            loaded,
            ["order_id", "amount"],
            "curated_orders",
        )
    except ValueError as error:
        assert "Missing rows: 1" in str(error)
        assert "unexpected rows: 1" in str(error)
    else:
        raise AssertionError("Different loaded records were accepted")


def test_reconcile_loaded_data_rejects_different_schemas(spark):
    expected = make_records_df(
        spark,
        [("A101", 10.0)],
    )

    loaded_schema = StructType([
        StructField("order_id", StringType(), False),
        StructField("amount", StringType(), False),
    ])

    loaded = spark.createDataFrame(
        [("A101", "10.0")],
        loaded_schema,
    )

    try:
        reconcile_loaded_data(
            expected,
            loaded,
            ["order_id", "amount"],
            "curated_orders",
        )
    except ValueError as error:
        assert "schemas differ" in str(error)
    else:
        raise AssertionError("Different schemas were accepted")


def main():
    spark = build_spark_session(
        "test_reconciliation",
        master="local[1]",
    )

    checks = [
        test_count_outcomes,
        test_count_outcomes_rejects_unexpected_values,
        test_reconcile_outcome_counts,
        test_reconcile_outcome_counts_rejects_unaccounted_rows,
        test_reconcile_outcome_counts_rejects_negative_counts,
        test_reconcile_loaded_data_accepts_matching_records,
        test_reconcile_loaded_data_detects_missing_and_unexpected_rows,
        test_reconcile_loaded_data_rejects_different_schemas,
    ]

    try:
        for check in checks:
            if check.__code__.co_argcount:
                check(spark)
            else:
                check()

            print(f"PASS {check.__name__}")

        print(f"\nAll {len(checks)} checks passed.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
