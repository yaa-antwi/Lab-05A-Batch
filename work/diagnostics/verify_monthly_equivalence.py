#!/usr/bin/env python3
"""Compare full rebuild and monthly reprocessing snapshots.

This diagnostic reads historical Iceberg snapshots without
modifying the curated tables.

The historical verification filename must be supplied explicitly.
The local Module 5B baseline supplies the protected snapshots.
"""

import argparse
import json
import os
import re
import sys

from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from pyspark.sql import functions as F

from common.spark_results import compare_rows
from common.spark_session import (
    build_spark_session,
    stop_spark_session,
)
from common.iceberg_checks import (
    require_warehouse,
    current_snapshot,
)
from common.write_guard import pipeline_access


EVIDENCE = ROOT / "evidence"

WAREHOUSE = "/home/jovyan/lake/warehouse"

AFTER = EVIDENCE / "module_5b_baseline.json"

TAG = "module_5b_baseline"

MONTHS = (
    "2025-03",
    "2026-08",
    "2024-11",
)

TABLES = {
    "fact_clickstream_event": "event_month",
    "fact_order_line_original": "order_month",
    "fact_order_line_corrected": "order_month",
    "finance_correction_audit": "affected_order_month",
    "source_reconciliation_counts": "business_month",
    "source_exceptions": "business_month",
}

UNCHANGED_TABLES = (
    "dim_product",
    "dim_promotion",
    "fact_promotion_performance",
)

EXCLUDED_COLUMNS = {
    "source_reconciliation_counts": {
        "run_id",
        "built_at",
    },
}


def parse_args():
    parser = argparse.ArgumentParser(
        description=__doc__,
        allow_abbrev=False,
    )

    parser.add_argument(
        "--before",
        required=True,
        metavar="FILENAME",
        help=(
            "Historical table verification filename "
            "captured before the monthly replacements."
        ),
    )

    return parser.parse_args()


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def qualified(name):
    return f"lake.curated.{name}"


def validate_snapshot(value):
    value = str(value)

    check(
        value.isascii()
        and value.isdigit()
        and 0 < int(value) < 2**63,
        f"Invalid snapshot ID: {value}",
    )

    return value


def read_evidence(path):
    """Read an existing evidence file without following symlinks."""

    check(
        path.is_file() and not path.is_symlink(),
        f"Evidence file unavailable: {path}",
    )

    return json.loads(
        path.read_text(encoding="utf-8-sig")
    )


def load_references(before_filename):
    """Load and validate the original and protected snapshots."""

    check(
        bool(
            re.fullmatch(
                r"\d{4}-\d{2}-\d{2}_\d{6}"
                r"(?:_\d{6})?"
                r"_historical_table_verification\.json",
                before_filename,
            )
        ),
        "Expected a historical verification filename "
        "without a directory.",
    )

    before_path = EVIDENCE / before_filename

    before = read_evidence(before_path)
    after = read_evidence(AFTER)

    check(
        before["status"] == "PASS",
        "Full rebuild verification did not pass.",
    )

    check(
        before["warehouse"] == WAREHOUSE
        and after["warehouse"] == WAREHOUSE,
        "Unexpected historical warehouse.",
    )

    check(
        before["snapshots_stable"] is True,
        "Original verification reported unstable snapshots.",
    )

    check(
        before["initial_snapshots"]
        == before["final_snapshots"],
        "Full rebuild verification changed snapshots.",
    )

    check(
        after["reconciliation_status"] == "PASS",
        "Module 5B reconciliation did not pass.",
    )

    check(
        after["source_module"] == "05A"
        and after["target_module"] == "05B",
        "Unexpected handover modules.",
    )

    expected_tables = {
        qualified(name)
        for name in (
            *TABLES,
            *UNCHANGED_TABLES,
        )
    }

    old = before["initial_snapshots"]
    new = after["snapshots"]

    check(
        set(old) == expected_tables
        and set(new) == expected_tables,
        "Unexpected historical table coverage.",
    )

    old = {
        table: validate_snapshot(value)
        for table, value in old.items()
    }

    new = {
        table: validate_snapshot(value)
        for table, value in new.items()
    }

    check(
        old[qualified("fact_clickstream_event")]
        != new[qualified("fact_clickstream_event")],
        "The supplied verification does not identify "
        "a different clickstream snapshot.",
    )

    return old, new


def verify_references(spark, old, new):
    """Confirm that the required snapshots and tags remain available."""

    for table in old:
        spark.catalog.refreshTable(table)

        expected_ids = {
            int(old[table]),
            int(new[table]),
        }

        rows = (
            spark.table(table + ".snapshots")
            .where(
                F.col("snapshot_id").isin(
                    *sorted(expected_ids)
                )
            )
            .select("snapshot_id")
            .take(2)
        )

        available_ids = {
            int(row["snapshot_id"])
            for row in rows
        }

        check(
            available_ids == expected_ids,
            f"Required historical snapshot missing: {table}",
        )

        refs = (
            spark.table(table + ".refs")
            .where(F.col("name") == TAG)
            .select(
                "name",
                "type",
                "snapshot_id",
            )
            .take(2)
        )

        check(
            len(refs) == 1,
            f"Missing or ambiguous Module 5B tag: {table}",
        )

        tag = refs[0]

        check(
            tag["type"].upper() == "TAG"
            and str(tag["snapshot_id"]) == new[table],
            f"Unexpected Module 5B tag: {table}",
        )


def read_snapshot(spark, table, snapshot):
    """Read a specific Iceberg snapshot using Spark time travel."""

    return (
        spark.read
        .option("versionAsOf", str(snapshot))
        .table(table)
    )


def compare_month(
    spark,
    name,
    month_column,
    month,
    old_snapshot,
    new_snapshot,
):
    """Compare business records while preserving duplicate counts."""

    table = qualified(name)
    started = perf_counter()

    old = read_snapshot(
        spark,
        table,
        old_snapshot,
    )

    new = read_snapshot(
        spark,
        table,
        new_snapshot,
    )

    check(
        month_column in old.columns
        and month_column in new.columns,
        f"Missing month column: {table}",
    )

    excluded = EXCLUDED_COLUMNS.get(name, set())

    old_columns = [
        column
        for column in old.columns
        if column not in excluded
    ]

    new_columns = [
        column
        for column in new.columns
        if column not in excluded
    ]

    check(
        set(old_columns) == set(new_columns),
        f"Business schema changed: {table}",
    )

    old = (
        old.where(F.col(month_column) == month)
        .select(*old_columns)
    )

    new = (
        new.where(F.col(month_column) == month)
        .select(*old_columns)
    )

    old_types = [
        (field.name, field.dataType)
        for field in old.schema.fields
    ]

    new_types = [
        (field.name, field.dataType)
        for field in new.schema.fields
    ]

    check(
        old_types == new_types,
        f"Business data types changed: {table}",
    )

    # The shared helper compares complete records inside Spark.
    # Only the four aggregate results return to the driver.
    counts = compare_rows(old, new)

    old_count = counts["before"]
    new_count = counts["after"]
    missing = counts["missing"]
    additional = counts["additional"]

    passed = (
        old_count == new_count
        and missing == 0
        and additional == 0
    )

    result = {
        "table": table,
        "month": month,
        "before_snapshot": old_snapshot,
        "after_snapshot": new_snapshot,
        "before_rows": old_count,
        "after_rows": new_count,
        "missing_or_changed_rows": missing,
        "additional_or_changed_rows": additional,
        "excluded_columns": sorted(excluded),
        "seconds": round(
            perf_counter() - started,
            3,
        ),
        "status": "PASS" if passed else "FAIL",
    }

    print(
        f"TABLE={name} "
        f"MONTH={month} "
        f"BEFORE={old_count} "
        f"AFTER={new_count} "
        f"MISSING={missing} "
        f"ADDITIONAL={additional} "
        f"SECONDS={result['seconds']} "
        f"STATUS={result['status']}",
        flush=True,
    )

    return result


def main():
    args = parse_args()

    run_id = "monthly_equivalence_" + uuid4().hex

    EVIDENCE.mkdir(
        parents=True,
        exist_ok=True,
    )

    output = EVIDENCE / f"{run_id}.json"

    report = {
        "run_id": run_id,
        "started_utc": utc_now(),
        "status": "FAIL",
        "historical_verification": args.before,
        "protected_baseline": AFTER.name,
        "months": list(MONTHS),
        "comparisons": [],
        "unchanged_tables": {},
        "live_snapshots_stable": False,
        "protected_tags_stable": False,
    }

    print(f"RUN_ID={run_id}", flush=True)

    try:
        check(
            os.getenv("KK_TRIAL") != "1",
            "This diagnostic requires the historical catalog.",
        )

        old, new = load_references(args.before)

        with pipeline_access(
            run_id,
            read_only=True,
        ) as guard:

            spark = build_spark_session(
                "05A-Monthly-Equivalence"
            )

            try:
                require_warehouse(spark)

                spark.conf.set(
                    "spark.sql.session.timeZone",
                    "UTC",
                )

                heads = guard.watch(
                    list(old),
                    lambda table: current_snapshot(
                        spark,
                        table,
                    ),
                )

                check(
                    all(heads.values()),
                    "One or more live tables are missing.",
                )

                verify_references(
                    spark,
                    old,
                    new,
                )

                report["spark_application_id"] = (
                    spark.sparkContext.applicationId
                )

                report["spark_version"] = spark.version

                for name in UNCHANGED_TABLES:
                    table = qualified(name)

                    passed = old[table] == new[table]

                    report["unchanged_tables"][table] = passed

                    print(
                        f"UNCHANGED_TABLE={table} "
                        f"PASS={passed}",
                        flush=True,
                    )

                for month in MONTHS:
                    for name, month_column in TABLES.items():
                        table = qualified(name)

                        result = compare_month(
                            spark,
                            name,
                            month_column,
                            month,
                            old[table],
                            new[table],
                        )

                        report["comparisons"].append(result)

                verify_references(
                    spark,
                    old,
                    new,
                )

                guard.finish()

                report["live_snapshots_stable"] = True
                report["protected_tags_stable"] = True

                passed = sum(
                    result["status"] == "PASS"
                    for result in report["comparisons"]
                )

                total = len(report["comparisons"])
                expected = len(MONTHS) * len(TABLES)

                report["passed_comparisons"] = passed
                report["total_comparisons"] = total

                print(
                    f"MONTHLY_COMPARISONS={passed}/{total}",
                    flush=True,
                )

                check(
                    passed == total == expected,
                    "Monthly record equivalence failed.",
                )

                check(
                    all(report["unchanged_tables"].values()),
                    "A table expected to remain unchanged "
                    "has a different snapshot.",
                )

                print(
                    "TAGS_VERIFIED=9 "
                    "LIVE_SNAPSHOTS_STABLE=TRUE",
                    flush=True,
                )

            finally:
                stop_spark_session(spark)

        report["status"] = "SUCCESS"

    except BaseException as exc:
        report["status"] = "FAIL"
        report["error"] = f"{type(exc).__name__}: {exc}"
        raise

    finally:
        report["finished_utc"] = utc_now()

        with output.open(
            "x",
            encoding="utf-8",
        ) as stream:
            json.dump(
                report,
                stream,
                indent=2,
                default=str,
            )

        print(f"EVIDENCE={output}")
        print("STATUS=" + report["status"])


if __name__ == "__main__":
    main()