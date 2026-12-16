
"""Remove obsolete, entirely-null columns from the curated event table."""

import sys
from pathlib import Path

WORK_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORK_ROOT))

from common.spark_session import (
    build_spark_session,
    stop_spark_session,
)


TABLE = "lake.curated.fact_clickstream_event"

OBSOLETE_COLUMNS = [
    "year",
    "month",
    "price_pesewas",
    "ingest_date",
]

REQUIRED_COLUMNS = {
    "event_id",
    "source_system",
    "event_ts",
    "event_date",
    "event_month",
    "event_type",
    "customer_id",
    "product_id",
    "category",
    "order_id",
    "price_ghs",
    "session_id",
    "device",
    "city",
    "referrer",
    "app_version",
    "source_file",
}


def main():
    spark = None

    try:
        spark = build_spark_session(
            "DE05 Clean Curated Clickstream Schema"
        )

        if not spark.catalog.tableExists(TABLE):
            raise RuntimeError(f"Table does not exist: {TABLE}")

        before_columns = set(spark.table(TABLE).columns)

        print("BEFORE")
        print("Column count:", len(before_columns))
        print("Obsolete columns present:", sorted(
            before_columns.intersection(OBSOLETE_COLUMNS)
        ))

        missing = REQUIRED_COLUMNS - before_columns

        if missing:
            raise ValueError(
                f"Required columns missing before cleanup: {sorted(missing)}"
            )

        # Remove each obsolete column through Iceberg schema evolution.
        for column in OBSOLETE_COLUMNS:
            if column in before_columns:
                print(f"Dropping column: {column}")

                spark.sql(
                    f"ALTER TABLE {TABLE} DROP COLUMN {column}"
                )

        # Validate the resulting schema.
        result = spark.table(TABLE)
        after_columns = set(result.columns)

        print("\nAFTER")
        print("Column count:", len(after_columns))
        print("Columns:", result.columns)

        remaining = after_columns.intersection(OBSOLETE_COLUMNS)

        if remaining:
            raise AssertionError(
                f"Obsolete columns remain: {sorted(remaining)}"
            )

        if not REQUIRED_COLUMNS.issubset(after_columns):
            raise AssertionError(
                "One or more required columns are missing."
            )

        # Confirm that the existing data remains readable.
        print("\nREAD-BACK SAMPLE")
        result.select(
            "event_id",
            "event_type",
            "event_ts",
            "event_month",
            "price_ghs",
        ).show(5, truncate=False)

        print("\nSCHEMA CLEANUP: SUCCESS")

    except Exception:
        print("\nSCHEMA CLEANUP: FAILED")
        raise

    finally:
        stop_spark_session(spark)


if __name__ == "__main__":
    main()
