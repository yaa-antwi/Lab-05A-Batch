#!/usr/bin/env python3
"""Reconcile Module 5A history for Module 5B handover.

Read-only with respect to Iceberg.

Outputs:
    evidence/<timestamp>_handover_reconciliation.json
"""

import argparse
import re
import json
import sys

from datetime import datetime, timezone
from pathlib import Path

WORK_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORK_ROOT))

from common.spark_results import bounded_rows

from pyspark.sql import functions as F

from common.spark_session import (
    build_spark_session,
    stop_spark_session,
)

from common.iceberg_checks import current_snapshot


NAMESPACE = "lake.curated"
WAREHOUSE = "/home/jovyan/lake/warehouse"

TABLES = (
    "fact_clickstream_event",
    "fact_order_line_original",
    "fact_order_line_corrected",
    "finance_correction_audit",
    "dim_product",
    "dim_promotion",
    "source_reconciliation_counts",
    "source_exceptions",
    "fact_promotion_performance",
)


def capture_snapshots(spark):
    snapshots = {}

    for name in TABLES:
        table = f"{NAMESPACE}.{name}"
        snapshot = current_snapshot(spark, table)

        if snapshot is None:
            raise RuntimeError(
                f"Missing snapshot: {table}"
            )

        snapshots[table] = str(snapshot)

    return snapshots


def load_evidence(source):
    report = json.loads(
        source.read_text(encoding="utf-8")
    )

    if report.get("status") != "PASS":
        raise RuntimeError(
            "Historical verification did not pass."
        )

    if report.get("warehouse") != WAREHOUSE:
        raise RuntimeError(
            "Historical evidence warehouse mismatch."
        )

    if report.get("snapshots_stable") is not True:
        raise RuntimeError(
            "Historical evidence contains unstable snapshots."
        )

    before = report["initial_snapshots"]
    after = report["final_snapshots"]

    if before != after:
        raise RuntimeError(
            "Historical evidence snapshots differ."
        )

    required = {
        f"{NAMESPACE}.{name}"
        for name in TABLES
    }

    if set(before) != required:
        raise RuntimeError(
            "Historical evidence is incomplete."
        )

    # Normalise snapshot IDs without losing precision.
    snapshots = {
        table: str(snapshot)
        for table, snapshot in before.items()
    }

    return report, snapshots


def read_table(spark, name, snapshots):
    table = f"{NAMESPACE}.{name}"

    return (
        spark.read
        .option("versionAsOf", snapshots[table])
        .table(table)
    )


def summary_rows(df):
    return [
        row.asDict(recursive=True)
        for row in bounded_rows(df, 256)
    ]


def reconcile_sources(spark, snapshots):
    counts = read_table(
        spark,
        "source_reconciliation_counts",
        snapshots,
    )

    result = (
        counts
        .groupBy(
            "source_name",
            "outcome",
            "reason",
        )
        .agg(
            F.sum("row_count").alias("records")
        )
        .orderBy(
            "source_name",
            "outcome",
            "reason",
        )
    )

    print("\nSOURCE RECONCILIATION BY OUTCOME")

    rows = summary_rows(result)
    for row in rows:
        print(row)
    return rows


def reconcile_exceptions(spark, snapshots):
    exceptions = read_table(
        spark,
        "source_exceptions",
        snapshots,
    )

    result = (
        exceptions
        .groupBy(
            "source_name",
            "outcome",
            "reason",
        )
        .count()
        .orderBy(
            "source_name",
            "outcome",
            "reason",
        )
    )

    print("\nSOURCE EXCEPTIONS BY REASON")

    rows = summary_rows(result)
    for row in rows:
        print(row)
    return rows


def reconcile_clickstream(spark, snapshots):
    events = read_table(
        spark,
        "fact_clickstream_event",
        snapshots,
    )

    # One grouped aggregation supplies coverage,
    # event definitions and category-level counts.

    result = (
        events
        .groupBy(
            "source_system",
            "event_type",
            "category",
        )
        .agg(
            F.count("*").alias("events"),
            F.min("event_ts").alias("first_event_ts"),
            F.max("event_ts").alias("last_event_ts"),
            F.min("event_date").alias("first_event_date"),
            F.max("event_date").alias("last_event_date"),
            F.count(
                F.when(
                    F.col("event_ts").isNull(),
                    1,
                )
            ).alias("missing_timestamps"),
            F.count(
                F.when(
                    F.col("product_id").isNull(),
                    1,
                )
            ).alias("missing_product_ids"),
        )
        .orderBy(
            "source_system",
            "event_type",
            "category",
        )
    )

    rows = summary_rows(result)

    print("\nHISTORICAL CLICKSTREAM COVERAGE")

    for row in rows:
        print(row)

    return rows


def reconcile_orders(spark, snapshots):
    original = read_table(
        spark,
        "fact_order_line_original",
        snapshots,
    )

    corrected = read_table(
        spark,
        "fact_order_line_corrected",
        snapshots,
    )

    original_summary = (
        original
        .groupBy("source_system")
        .agg(
            F.count("*").alias("export_versions"),
            F.min("order_date").alias("first_order_date"),
            F.max("order_date").alias("last_order_date"),
            F.min("order_ts").alias("first_order_ts"),
            F.max("order_ts").alias("last_order_ts"),
        )
        .orderBy("source_system")
    )

    corrected_summary = (
        corrected
        .groupBy(
            "source_system",
            "status",
            "finance_corrected",
            "finance_reason",
        )
        .agg(
            F.count("*").alias("order_lines"),
            F.min("order_date").alias("first_order_date"),
            F.max("order_date").alias("last_order_date"),
            F.sum("gross_line_value").alias("gross_value"),
            F.sum("discount_ghs").alias("discount"),
            F.sum("net_revenue_ghs").alias("net_revenue"),
        )
        .orderBy(
            "source_system",
            "status",
            "finance_corrected",
            "finance_reason",
        )
    )

    original_rows = summary_rows(original_summary)
    corrected_rows = summary_rows(corrected_summary)

    original_total = sum(
        row["export_versions"]
        for row in original_rows
    )

    corrected_total = sum(
        row["order_lines"]
        for row in corrected_rows
    )

    print("\nORDER RECONCILIATION")

    print(f"ORIGINAL={original_total:,}")
    print(f"CORRECTED={corrected_total:,}")

    print(
        f"DIFFERENCE="
        f"{original_total - corrected_total:,}"
    )

    print("\nCORRECTED ORDER OUTCOMES")

    for row in corrected_rows:
        print(row)

    return {
        "original_total": original_total,
        "corrected_total": corrected_total,
        "difference": original_total - corrected_total,
        "original_by_source": original_rows,
        "corrected_by_outcome": corrected_rows,
    }


def reconcile_products(spark, snapshots):
    products = read_table(
        spark,
        "dim_product",
        snapshots,
    )

    result = (
        products
        .groupBy("category")
        .agg(
            F.count("*").alias("products"),
            F.countDistinct(
                "product_id"
            ).alias("distinct_products"),
        )
        .orderBy("category")
    )

    rows = summary_rows(result)

    print("\nPRODUCT CATEGORIES")

    for row in rows:
        print(row)

    return rows


def select_input():
    """Require a specific report so an unrelated run cannot be selected by date."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verification", required=True, metavar="FILENAME",
                        help="Exact historical_table_verification filename in work/evidence")
    name = parser.parse_args().verification
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}_\d{6}(?:_\d{6})?_historical_table_verification\.json", name):
        parser.error("Expected a timestamped historical_table_verification filename without directories.")
    folder = WORK_ROOT / "evidence"
    path = folder / name
    if not path.is_file() or path.is_symlink():
        parser.error(f"Expected a regular report file at {path}")
    return path


def main():
    source = select_input()
    spark = None

    timestamp = datetime.now(timezone.utc)

    report = {
        "created_at": timestamp.isoformat(),
        "warehouse": WAREHOUSE,
        "status": "INCOMPLETE",
        "handover_status": "PENDING_REVIEW",
        "historical_evidence": str(source),
    }

    try:
        previous, expected_snapshots = load_evidence(source)

        spark = build_spark_session(
            "05A-Reconcile-Handover"
        )

        warehouse = spark.conf.get(
            "spark.sql.catalog.lake.warehouse"
        )

        warehouse = (
            warehouse.removeprefix("file:")
            .rstrip("/")
        )

        if warehouse != WAREHOUSE:
            raise RuntimeError(
                "Incorrect historical warehouse."
            )

        before = capture_snapshots(spark)

        if before != expected_snapshots:
            raise RuntimeError(
                "Current snapshots differ from the "
                "successfully verified historical state."
            )

        report["candidate_snapshots"] = before

        # Reuse successful Finance evidence.
        finance = previous["finance"]

        if (
            finance.get("passed") is not True
            or finance.get("actual") != {
                "applied": 1884,
                "duplicate": 2,
                "unmatched": 5,
            }
        ):
            raise RuntimeError(
                "Finance reconciliation evidence is invalid."
            )

        report["finance_reconciliation"] = finance

        report["source_reconciliation"] = (
            reconcile_sources(spark, before)
        )

        report["source_exceptions"] = (
            reconcile_exceptions(spark, before)
        )

        report["clickstream"] = (
            reconcile_clickstream(spark, before)
        )

        report["orders"] = (
            reconcile_orders(spark, before)
        )

        report["product_categories"] = (
            reconcile_products(spark, before)
        )

        after = capture_snapshots(spark)

        report["final_snapshots"] = after

        report["snapshots_stable"] = before == after

        if before != after:
            raise RuntimeError(
                "Historical snapshots changed "
                "during reconciliation."
            )

        report["status"] = "SUCCESS"

        print("\nRECONCILIATION_COLLECTION=SUCCESS")
        print("HANDOVER_STATUS=PENDING_REVIEW")
        print("SNAPSHOTS_STABLE=TRUE")

    except Exception as error:
        report["status"] = "FAIL"
        report["error"] = str(error)
        raise

    finally:
        output_dir = WORK_ROOT / "evidence"

        output_dir.mkdir(
            parents=True,
            exist_ok=True,
        )

        output = output_dir / (
            timestamp.strftime("%Y-%m-%d_%H%M%S_%f")
            + "_handover_reconciliation.json"
        )

        try:
            output.write_text(
                json.dumps(
                    report,
                    indent=2,
                    default=str,
                ),
                encoding="utf-8",
            )

            print(f"\nEVIDENCE={output}")
            print(f"STATUS={report['status']}")

        finally:
            if spark is not None:
                stop_spark_session(spark)


if __name__ == "__main__":
    main()
