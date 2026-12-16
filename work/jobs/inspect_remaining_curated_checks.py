
"""Inspect remaining Job 04 Iceberg validation points."""

from pathlib import Path
import sys

from pyspark.sql import functions as F

WORK_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORK_ROOT))

from common.spark_session import build_spark_session, stop_spark_session


def main():
    spark = build_spark_session(
        "KloudKart-05A-InspectRemainingCuratedChecks"
    )

    try:
        print("\n=== SOURCE RECONCILIATION COUNTS ===")

        counts_table = "lake.curated.source_reconciliation_counts"

        if spark.catalog.tableExists(counts_table):
            counts = spark.table(counts_table)

            print(f"ROWS: {counts.count()}")
            counts.printSchema()
            counts.show(100, truncate=False)

            print("\nNULL COUNTS:")
            null_checks = [
                F.count(
                    F.when(F.col(column).isNull(), 1)
                ).alias(f"null_{column}")
                for column in counts.columns
            ]
            counts.agg(*null_checks).show(truncate=False)

            print("\nTABLE DETAILS:")
            spark.sql(
                f"DESCRIBE TABLE EXTENDED {counts_table}"
            ).show(100, truncate=False)
        else:
            print("TABLE DOES NOT EXIST")

        print("\n=== CLICKSTREAM EXTRA COLUMN CHECK ===")

        events = spark.table("lake.curated.fact_clickstream_event")

        extra_columns = [
            "year",
            "month",
            "price_pesewas",
            "ingest_date",
        ]

        available = [
            column
            for column in extra_columns
            if column in events.columns
        ]

        print(f"TOTAL ROWS: {events.count():,}")

        expressions = []

        for column in available:
            expressions.extend([
                F.count(
                    F.when(F.col(column).isNull(), 1)
                ).alias(f"null_{column}"),
                F.count(
                    F.col(column)
                ).alias(f"populated_{column}"),
            ])

        if expressions:
            events.agg(*expressions).show(truncate=False)

        print("\nSAMPLE VALUES:")
        events.select(
            "event_ts",
            "event_date",
            "event_month",
            *available,
        ).show(20, truncate=False)

        print("\n=== CLICKSTREAM YEAR/MONTH CONSISTENCY ===")

        if "year" in available and "month" in available:
            events.select(
                F.count("*").alias("total_rows"),
                F.count(
                    F.when(
                        (F.col("year") != F.year("event_ts"))
                        | (F.col("month") != F.month("event_ts")),
                        1,
                    )
                ).alias("year_month_mismatches"),
            ).show(truncate=False)

    finally:
        stop_spark_session(spark)


if __name__ == "__main__":
    main()
