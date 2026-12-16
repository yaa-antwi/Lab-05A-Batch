
"""Test Iceberg DROP COLUMN on a disposable table."""

from pyspark.sql import SparkSession, types as T

import sys
from pathlib import Path

WORK_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORK_ROOT))

from common.spark_session import (
    build_spark_session,
    stop_spark_session,
)


TABLE = "lake.curated.schema_evolution_drop_column_test_20261216"


def main():
    spark = None
    table_created = False

    try:
        spark = build_spark_session(
            "DE05 Iceberg Drop Column Test"
        )

        print(f"Spark version: {spark.version}")
        print(f"Test table: {TABLE}")

        if spark.catalog.tableExists(TABLE):
            raise RuntimeError(
                f"Test table already exists: {TABLE}. "
                "Inspect it before running again."
            )

        schema = T.StructType([
            T.StructField("event_id", T.StringType(), False),
            T.StructField("obsolete_field", T.StringType(), True),
            T.StructField("event_type", T.StringType(), False),
        ])

        sample = spark.createDataFrame(
            [
                ("event_001", None, "page_view"),
                ("event_002", None, "cart_add"),
                ("event_003", None, "purchase"),
            ],
            schema=schema,
        )

        sample.writeTo(TABLE).create()
        table_created = True

        print("\nBEFORE DROP")
        print("Columns:", spark.table(TABLE).columns)
        print("Rows:", spark.table(TABLE).count())

        spark.sql(
            f"ALTER TABLE {TABLE} "
            "DROP COLUMN obsolete_field"
        )

        print("\nAFTER DROP")
        result = spark.table(TABLE)

        print("Columns:", result.columns)
        print("Rows:", result.count())

        expected_columns = {"event_id", "event_type"}

        if set(result.columns) != expected_columns:
            raise AssertionError(
                f"Unexpected columns: {result.columns}"
            )

        actual_rows = {
            (row["event_id"], row["event_type"])
            for row in result.collect()
        }

        expected_rows = {
            ("event_001", "page_view"),
            ("event_002", "cart_add"),
            ("event_003", "purchase"),
        }

        if actual_rows != expected_rows:
            raise AssertionError(
                f"Data changed after DROP COLUMN: {actual_rows}"
            )

        print("\nTEST RESULT: PASS")
        print("Column removed successfully.")
        print("Retained data is unchanged.")

    except Exception:
        print("\nTEST RESULT: FAILED")
        raise

    finally:
        if spark is not None and table_created:
            spark.sql(f"DROP TABLE IF EXISTS {TABLE}")
            print(f"\nDisposable table removed: {TABLE}")

        stop_spark_session(spark)


if __name__ == "__main__":
    main()
