#!/usr/bin/env python3
"""Compare full rebuild and monthly reprocessing snapshots."""

import json
import sys

from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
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

from pyspark.sql import functions as F


EVIDENCE = ROOT / "evidence"

WAREHOUSE = "/home/jovyan/lake/warehouse"

BEFORE = (
    EVIDENCE
    / "2026-12-18_111009_historical_table_verification.json"
)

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

# Exclude only operational metadata from the
# reconciliation summary comparison.
EXCLUDED_COLUMNS = {
    "source_reconciliation_counts": {
        "run_id",
        "built_at",
    },
}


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


def load_references():

    before = json.loads(BEFORE.read_bytes())
    after = json.loads(AFTER.read_bytes())

    check(
        before["status"] == "PASS",
        "Full rebuild verification did not pass",
    )

    check(
        before["warehouse"] == WAREHOUSE
        and after["warehouse"] == WAREHOUSE,
        "Unexpected warehouse",
    )

    check(
        before["initial_snapshots"]
        == before["final_snapshots"],
        "Full rebuild verification changed snapshots",
    )

    check(
        after["reconciliation_status"] == "PASS",
        "Module 5B reconciliation did not pass",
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
        "Unexpected table coverage",
    )

    return (
        {
            table: validate_snapshot(value)
            for table, value in old.items()
        },
        {
            table: validate_snapshot(value)
            for table, value in new.items()
        },
    )


def verify_references(spark, old, new):

    for table in old:

        spark.catalog.refreshTable(table)

        snapshots = {
            str(row["snapshot_id"])
            for row in (
                spark.table(table + ".snapshots")
                .select("snapshot_id").where(F.col("snapshot_id").isin(int(old[table]), int(new[table]))).take(2)
            )
        }

        check(
            old[table] in snapshots,
            f"Full rebuild snapshot missing: {table}",
        )

        check(
            new[table] in snapshots,
            f"Module 5B snapshot missing: {table}",
        )

        refs = {
            row["name"]: row.asDict()
            for row in spark.table(
                table + ".refs"
            ).where(F.col("name") == TAG).take(2)
        }

        tag = refs.get(TAG, {})

        check(
            tag.get("type", "").upper() == "TAG"
            and str(tag.get("snapshot_id"))
            == new[table],
            f"Unexpected Module 5B tag: {table}",
        )


def read_snapshot(spark, table, snapshot):

    return (
        spark.read
        .option("versionAsOf", snapshot)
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

    table = qualified(name)

    start = perf_counter()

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

    excluded = EXCLUDED_COLUMNS.get(
        name,
        set(),
    )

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
        old.where(
            F.col(month_column) == month
        )
        .select(*old_columns)
    )

    new = (
        new.where(
            F.col(month_column) == month
        )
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

    counts = compare_rows(old, new)
    old_count, new_count = counts["before"], counts["after"]
    missing, additional = counts["missing"], counts["additional"]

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
            perf_counter() - start,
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

    run_id = (
        "monthly_equivalence_"
        + uuid4().hex
    )

    output = EVIDENCE / (
        run_id + ".json"
    )

    report = {
        "run_id": run_id,
        "started_utc": utc_now(),
        "status": "FAIL",
        "comparisons": [],
        "unchanged_tables": {},
    }

    print(f"RUN_ID={run_id}", flush=True)

    try:

        old, new = load_references()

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

                guard.watch(
                    list(old),
                    lambda table: current_snapshot(
                        spark,
                        table,
                    ),
                )

                verify_references(
                    spark,
                    old,
                    new,
                )

                report["spark_application_id"] = (
                    spark.sparkContext.applicationId
                )

                for name in UNCHANGED_TABLES:

                    table = qualified(name)

                    passed = (
                        old[table] == new[table]
                    )

                    report["unchanged_tables"][
                        table
                    ] = passed

                    print(
                        f"UNCHANGED_TABLE={table} "
                        f"PASS={passed}"
                    )

                for month in MONTHS:

                    for name, month_column in (
                        TABLES.items()
                    ):

                        table = qualified(name)

                        result = compare_month(
                            spark,
                            name,
                            month_column,
                            month,
                            old[table],
                            new[table],
                        )

                        report["comparisons"].append(
                            result
                        )

                verify_references(
                    spark,
                    old,
                    new,
                )

                guard.finish()

                report["live_snapshots_stable"] = True

                passed = sum(
                    result["status"] == "PASS"
                    for result in report["comparisons"]
                )

                total = len(
                    report["comparisons"]
                )

                report["passed_comparisons"] = passed
                report["total_comparisons"] = total

                print(
                    f"MONTHLY_COMPARISONS="
                    f"{passed}/{total}"
                )

                check(
                    passed == total
                    and all(
                        report[
                            "unchanged_tables"
                        ].values()
                    ),
                    "Monthly equivalence failed",
                )

                report["status"] = "SUCCESS"

            finally:

                stop_spark_session(spark)

    except BaseException as exc:

        report["status"] = "FAIL"

        report["error"] = (
            f"{type(exc).__name__}: {exc}"
        )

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