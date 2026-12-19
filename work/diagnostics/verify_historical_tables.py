
#!/usr/bin/env python3
"""Verify and record the historical Iceberg tables.

This script is strictly read-only with respect to Iceberg.

Verification modes:
    Current:
        Verify the latest curated table snapshots.

    Baseline:
        Verify original snapshots using previously saved
        successful verification evidence.

Checks:
    - Historical warehouse location.
    - Existence of all nine curated tables.
    - Baseline evidence validity.
    - Iceberg snapshot accessibility.
    - Expected historical row counts.
    - Finance correction outcomes.
    - Source reconciliation totals.
    - Table schemas and current table descriptions.
    - Snapshot stability during verification.

Snapshot IDs provide a recovery reference.
They do not constitute a separate backup or retention protection.
"""

import argparse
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


# ---------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------

WAREHOUSE = "/home/jovyan/lake/warehouse"

NAMESPACE = "lake.curated"


EXPECTED_COUNTS = {
    "fact_clickstream_event": 107_493_310,
    "fact_order_line_original": 5_310_290,
    "fact_order_line_corrected": 5_089_479,
    "finance_correction_audit": 1_891,
    "dim_product": 1_200,
    "dim_promotion": 74,
    "source_reconciliation_counts": 55,
    "source_exceptions": 430_078,
    "fact_promotion_performance": 74,
}


EXPECTED_FINANCE = {
    "applied": 1_884,
    "duplicate": 2,
    "unmatched": 5,
}


EXPECTED_RAW_COUNTS = {
    "legacy_clickstream": 35_338_244,
    "platform_clickstream": 72_585_144,
    "legacy_orders": 1_594_772,
    "platform_orders": 3_715_518,
    "finance_corrections": 1_891,
}


# ---------------------------------------------------------------------
# Command-line arguments
# ---------------------------------------------------------------------

def parse_args():
    parser = argparse.ArgumentParser(
        description="Verify historical Iceberg tables."
    )

    parser.add_argument(
        "--baseline",
        type=Path,
        default=None,
        help="Previously verified historical evidence JSON.",
    )

    return parser.parse_args()


# ---------------------------------------------------------------------
# Baseline evidence validation
# ---------------------------------------------------------------------

def load_baseline(path):
    """Load snapshot IDs from successful historical evidence."""

    if not path.is_file():
        raise RuntimeError(
            f"Baseline evidence does not exist: {path}"
        )

    report = json.loads(
        path.read_text(encoding="utf-8")
    )

    if report.get("status") != "PASS":
        raise RuntimeError(
            "Baseline evidence must have PASS status."
        )

    if report.get("warehouse") != WAREHOUSE:
        raise RuntimeError(
            "Baseline belongs to a different warehouse."
        )

    if report.get("verification_mode", "current") != "current":
        raise RuntimeError(
            "Use the original current-state verification "
            "report as baseline evidence."
        )

    if report.get("snapshots_stable") is not True:
        raise RuntimeError(
            "Baseline snapshots were not stable."
        )

    snapshots = report.get("initial_snapshots", {})

    if snapshots != report.get("final_snapshots"):
        raise RuntimeError(
            "Baseline initial and final snapshots differ."
        )

    required = {
        f"{NAMESPACE}.{name}"
        for name in EXPECTED_COUNTS
    }

    if set(snapshots) != required:
        raise RuntimeError(
            "Baseline does not contain exactly "
            "the nine required tables."
        )

    for table, snapshot_id in snapshots.items():

        if type(snapshot_id) is not int or snapshot_id <= 0:
            raise RuntimeError(
                f"Invalid snapshot ID for {table}"
            )

    tables = report.get("tables", {})

    for name, expected in EXPECTED_COUNTS.items():

        result = tables.get(name, {})
        table = f"{NAMESPACE}.{name}"

        if (
            result.get("passed") is not True
            or result.get("actual_rows") != expected
            or result.get("snapshot", {}).get(
                "snapshot_id"
            ) != snapshots[table]
        ):
            raise RuntimeError(
                f"Invalid baseline verification for {name}"
            )

    for section, expected in (
        ("finance", EXPECTED_FINANCE),
        ("reconciliation", EXPECTED_RAW_COUNTS),
    ):

        result = report.get(section, {})

        if (
            result.get("passed") is not True
            or result.get("actual") != expected
        ):
            raise RuntimeError(
                f"Invalid baseline {section} results."
            )

    print(f"BASELINE_EVIDENCE={path}")
    print("BASELINE_EVIDENCE_VALIDATION=PASS")

    return snapshots


# ---------------------------------------------------------------------
# Warehouse verification
# ---------------------------------------------------------------------

def verify_warehouse(spark):
    """Ensure verification targets the historical warehouse."""

    actual = spark.conf.get(
        "spark.sql.catalog.lake.warehouse"
    )

    actual = actual.removeprefix("file:").rstrip("/")

    if actual != WAREHOUSE:
        raise RuntimeError(
            f"Incorrect warehouse: {actual}. "
            f"Expected: {WAREHOUSE}"
        )

    print(f"WAREHOUSE={actual}")


# ---------------------------------------------------------------------
# Snapshot verification
# ---------------------------------------------------------------------

def capture_snapshots(spark):
    """Capture the current snapshot of every required table."""

    snapshots = {}

    for name in EXPECTED_COUNTS:

        table = f"{NAMESPACE}.{name}"

        if not spark.catalog.tableExists(table):
            raise RuntimeError(
                f"Required table is missing: {table}"
            )

        snapshot_id = current_snapshot(
            spark,
            table,
        )

        if snapshot_id is None:
            raise RuntimeError(
                f"Table has no current snapshot: {table}"
            )

        snapshots[table] = snapshot_id

    return snapshots


def snapshot_details(spark, table, snapshot_id):
    """Read metadata for a specific Iceberg snapshot."""

    rows = (
        spark.table(f"{table}.snapshots")
        .filter(
            F.col("snapshot_id") == snapshot_id
        ).take(2)
    )

    if len(rows) != 1:
        raise RuntimeError(
            f"Unable to identify snapshot "
            f"{snapshot_id} for {table}"
        )

    row = rows[0].asDict(recursive=True)

    return {
        "snapshot_id": row["snapshot_id"],
        "parent_id": row["parent_id"],
        "committed_at": str(row["committed_at"]),
        "operation": row["operation"],
        "summary": row["summary"],
    }


def compare_snapshots(baseline, current):
    """Record differences between baseline and current snapshots."""

    comparison = {}

    print("\nBASELINE VS CURRENT SNAPSHOTS")

    for table, baseline_id in baseline.items():

        current_id = current[table]

        changed = baseline_id != current_id

        status = "CHANGED" if changed else "UNCHANGED"

        comparison[table] = {
            "baseline_snapshot": baseline_id,
            "current_snapshot": current_id,
            "changed": changed,
        }

        print(
            f"{status} TABLE={table} "
            f"BASELINE={baseline_id} "
            f"CURRENT={current_id}"
        )

    changed_count = sum(
        result["changed"]
        for result in comparison.values()
    )

    print(
        f"SNAPSHOT_COMPARISON "
        f"changed={changed_count} "
        f"unchanged={len(comparison) - changed_count}"
    )

    return comparison


# ---------------------------------------------------------------------
# Snapshot reading
# ---------------------------------------------------------------------

def read_snapshot(spark, table, snapshot_id):
    """Read an explicitly selected Iceberg snapshot."""

    return (
        spark.read
        .option("versionAsOf", str(snapshot_id))
        .table(table)
    )


# ---------------------------------------------------------------------
# Table verification
# ---------------------------------------------------------------------

def verify_table(
    spark,
    name,
    expected,
    snapshot_id,
):
    """Verify a table using its selected snapshot."""

    table = f"{NAMESPACE}.{name}"

    metadata = snapshot_details(
        spark,
        table,
        snapshot_id,
    )

    df = read_snapshot(
        spark,
        table,
        snapshot_id,
    )

    actual = df.count()

    passed = actual == expected

    status = "PASS" if passed else "FAIL"

    print(
        f"{status} TABLE={table} "
        f"EXPECTED={expected:,} "
        f"ACTUAL={actual:,} "
        f"SNAPSHOT={snapshot_id}"
    )

    # DESCRIBE TABLE EXTENDED describes the current table,
    # not necessarily its historical partition specification.

    description = [
        row.asDict(recursive=True)

        for row in bounded_rows(spark.sql(
            f"DESCRIBE TABLE EXTENDED {table}"
        ), 256)
    ]

    return {
        "table": table,
        "expected_rows": expected,
        "actual_rows": actual,
        "passed": passed,
        "snapshot": metadata,
        "schema": df.schema.jsonValue(),
        "table_description": description,
        "table_description_scope": "current",
    }


# ---------------------------------------------------------------------
# Finance verification
# ---------------------------------------------------------------------

def verify_finance(spark, snapshots):
    """Check Finance correction outcomes."""

    table = f"{NAMESPACE}.finance_correction_audit"

    df = read_snapshot(
        spark,
        table,
        snapshots[table],
    )

    actual = {
        row["application_status"]: row["count"]

        for row in (
            bounded_rows(
                df.groupBy("application_status")
                .count(),
                3,
            )
        )
    }

    passed = actual == EXPECTED_FINANCE

    print("\nFINANCE CORRECTIONS")

    for status, expected in EXPECTED_FINANCE.items():

        count = actual.get(status, 0)

        result = (
            "PASS" if count == expected else "FAIL"
        )

        print(
            f"{result} STATUS={status} "
            f"EXPECTED={expected:,} "
            f"ACTUAL={count:,}"
        )

    if not passed:
        print(f"FINANCE_ACTUAL_OUTCOMES={actual}")

    return {
        "expected": EXPECTED_FINANCE,
        "actual": actual,
        "passed": passed,
    }


# ---------------------------------------------------------------------
# Source reconciliation
# ---------------------------------------------------------------------

def verify_reconciliation(spark, snapshots):
    """Compare recorded reconciliation totals with the baseline."""

    table = f"{NAMESPACE}.source_reconciliation_counts"

    df = read_snapshot(
        spark,
        table,
        snapshots[table],
    )

    # Accommodate known count-column names.
    # Reject unknown contracts instead of guessing silently.

    count_columns = [
        name

        for name in (
            "row_count",
            "record_count",
            "count",
        )

        if name in df.columns
    ]

    if (
        "source_name" not in df.columns
        or len(count_columns) != 1
    ):
        raise RuntimeError(
            "Unexpected reconciliation schema: "
            f"{df.columns}"
        )

    count_column = count_columns[0]

    actual = {
        row["source_name"]: row["total"]

        for row in (
            bounded_rows(
                df.groupBy("source_name")
                .agg(
                    F.sum(count_column).alias("total")
                ),
                8,
            )
        )
    }

    passed = actual == EXPECTED_RAW_COUNTS

    print("\nSOURCE RECONCILIATION")

    for source, expected in EXPECTED_RAW_COUNTS.items():

        count = actual.get(source, 0)

        result = (
            "PASS" if count == expected else "FAIL"
        )

        print(
            f"{result} SOURCE={source} "
            f"EXPECTED={expected:,} "
            f"ACCOUNTED={count:,}"
        )

    if not passed:
        print(f"RECONCILIATION_ACTUAL_TOTALS={actual}")

    return {
        "expected": EXPECTED_RAW_COUNTS,
        "actual": actual,
        "passed": passed,
    }


# ---------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------

def main():

    args = parse_args()

    spark = None

    timestamp = datetime.now(timezone.utc)

    mode = (
        "baseline"
        if args.baseline is not None
        else "current"
    )

    report = {
        "verified_at": timestamp.isoformat(),
        "warehouse": WAREHOUSE,
        "verification_mode": mode,
        "baseline_evidence": (
            str(args.baseline)
            if args.baseline is not None
            else None
        ),
        "status": "INCOMPLETE",
        "tables": {},
    }

    try:

        print(f"VERIFICATION_MODE={mode.upper()}")

        # Validate baseline evidence before starting Spark.

        baseline = (
            load_baseline(args.baseline)
            if args.baseline is not None
            else None
        )

        spark = build_spark_session(
            "05A-Verify-Historical-Tables"
        )

        verify_warehouse(spark)

        print("\nCAPTURING INITIAL CURRENT SNAPSHOTS")

        before = capture_snapshots(spark)

        report["initial_snapshots"] = before

        # Select the snapshots to verify.

        if baseline is not None:

            selected = baseline

            report["snapshot_comparison"] = (
                compare_snapshots(
                    baseline,
                    before,
                )
            )

        else:

            selected = before

        report["verified_snapshots"] = selected

        print(
            f"\nVERIFYING CURATED TABLES "
            f"MODE={mode.upper()}"
        )

        for name, expected in EXPECTED_COUNTS.items():

            table = f"{NAMESPACE}.{name}"

            report["tables"][name] = verify_table(
                spark,
                name,
                expected,
                selected[table],
            )

        report["finance"] = verify_finance(
            spark,
            selected,
        )

        report["reconciliation"] = verify_reconciliation(
            spark,
            selected,
        )

        # Compare current snapshots before and after verification.
        # Historical verification must not change current snapshots.

        print("\nVERIFYING CURRENT SNAPSHOT STABILITY")

        after = capture_snapshots(spark)

        report["final_snapshots"] = after

        stable = before == after

        report["snapshots_stable"] = stable

        if stable:

            print(
                "PASS No current snapshot changes detected"
            )

        else:

            print(
                "FAIL Current snapshots changed "
                "during verification"
            )

            report["unexpected_snapshot_changes"] = {
                table: {
                    "before": before[table],
                    "after": after[table],
                }

                for table in before

                if before[table] != after[table]
            }

        tables_passed = (
            len(report["tables"]) == len(EXPECTED_COUNTS)
            and all(
                result["passed"]
                for result in report["tables"].values()
            )
        )

        passed = all([
            tables_passed,
            report["finance"]["passed"],
            report["reconciliation"]["passed"],
            stable,
        ])

        report["status"] = (
            "PASS" if passed else "FAIL"
        )

        if mode == "baseline":

            report["baseline_verification_passed"] = passed

            print(
                "\nBASELINE_VERIFICATION_STATUS="
                f"{report['status']}"
            )

        else:

            print(
                "\nCURRENT_VERIFICATION_STATUS="
                f"{report['status']}"
            )

    except Exception as error:

        report["status"] = "FAIL"

        report["error"] = str(error)

        raise

    finally:

        # Save evidence even when verification fails.

        output_dir = WORK_ROOT / "evidence"

        output_dir.mkdir(
            parents=True,
            exist_ok=True,
        )

        suffix = (
            "_historical_baseline_verification.json"
            if mode == "baseline"
            else "_historical_table_verification.json"
        )

        output_file = output_dir / (
            timestamp.strftime("%Y-%m-%d_%H%M%S_%f")
            + suffix
        )

        try:

            output_file.write_text(
                json.dumps(
                    report,
                    indent=2,
                    default=str,
                ),
                encoding="utf-8",
            )

            print(f"\nEVIDENCE={output_file}")

            print(
                f"VERIFICATION_STATUS={report['status']}"
            )

        finally:

            if spark is not None:
                stop_spark_session(spark)

    if report["status"] != "PASS":
        sys.exit(1)


if __name__ == "__main__":
    main()
