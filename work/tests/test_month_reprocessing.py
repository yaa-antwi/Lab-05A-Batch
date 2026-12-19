"""Compare a reprocessed trial month with an earlier full trial build, read only."""
import argparse
import json
from pathlib import Path
import re
import sys

WORK = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORK))
from common.spark_results import compare_rows
from common.write_guard import pipeline_access
from common.spark_session import build_spark_session, stop_spark_session
from common.iceberg_checks import current_snapshot

TRIAL = Path("/home/jovyan/lake/05a-trial/warehouse")
CONTROL = Path("/home/jovyan/lake/05a-control/trial")
PARTITIONS = {
    "fact_clickstream_event": "event_month",
    "fact_order_line_original": "order_month",
    "fact_order_line_corrected": "order_month",
    "finance_correction_audit": "affected_order_month",
    "source_reconciliation_counts": "business_month",
    "source_exceptions": "business_month",
    "fact_promotion_performance": None,
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("month")
    parser.add_argument("full_run", help="Job 04 run ID from the trial timing record")
    args = parser.parse_args()
    if (not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", args.month)
            or not "2024-10" <= args.month <= "2026-09"
            or not re.fullmatch(r"\d{8}_\d{6}_[a-f0-9]{6}", args.full_run)):
        parser.error("Expected YYYY-MM and a Job 04 run ID")
    with pipeline_access("compare_month", read_only=True, folder=CONTROL):
        record = json.loads((CONTROL / f"{args.full_run}.verified.json").read_text())
        baseline = record["observed_after"]
        if len(baseline) != 9 or record["run_id"] != args.full_run:
            raise ValueError("Expected a completed nine-table build")
        spark = build_spark_session("05A-CompareMonth")
        try:
            if Path(spark.conf.get("spark.sql.catalog.lake.warehouse").removeprefix("file:")) != TRIAL:
                raise ValueError("This check is restricted to the trial warehouse")
            # Match this particular month to a completed monthly run. A change in
            # another month or a second full build is insufficient evidence.
            counts = spark.table("lake.curated.source_reconciliation_counts")
            runs = counts.where(counts.business_month == args.month).select("run_id").distinct().take(2)
            if len(runs) != 1 or runs[0][0] == args.full_run:
                raise ValueError("Expected a new run for the requested month")
            applied = runs[0][0]
            if not re.fullmatch(r"\d{8}_\d{6}_[a-f0-9]{6}", applied or ""):
                raise ValueError("Invalid monthly run ID")
            journal = json.loads((CONTROL / f"{applied}.verified.json").read_text())
            required = {"lake.curated." + key for key, field in PARTITIONS.items() if field}
            observed = journal["observed_after"]
            if (journal["run_id"] != applied or not required.issubset(observed)
                    or set(observed) - required - {"lake.curated.fact_promotion_performance"}):
                raise ValueError("Expected a verified monthly publication")
            for name, month_field in PARTITIONS.items():
                table = "lake.curated." + name
                snapshot = baseline[table]
                current = current_snapshot(spark, table)
                if current != observed.get(table, journal["before"][table]):
                    raise ValueError("Run this comparison immediately after the selected apply")
                if name == "fact_clickstream_event" and snapshot == current:
                    raise ValueError("No monthly event write since the full build")
                previous = spark.read.option("versionAsOf", str(snapshot)).table(table)
                actual = spark.table(table)
                if month_field:
                    previous = previous.where(previous[month_field] == args.month)
                    actual = actual.where(actual[month_field] == args.month)
                if name == "source_reconciliation_counts":
                    previous = previous.drop("run_id", "built_at")
                    actual = actual.drop("run_id", "built_at")
                if set(previous.columns) != set(actual.columns):
                    raise ValueError(f"Column mismatch in {name}")
                actual = actual.select(*previous.columns)
                differences = compare_rows(previous, actual)
                if differences["missing"] or differences["additional"]:
                    raise ValueError(f"Row mismatch in {name} for {args.month}")
                print(f"MATCH table={table} full={snapshot} current={current}")
            print(f"MONTH_PARITY month={args.month} full_run={args.full_run} applied={applied} differences=0")
        finally:
            stop_spark_session(spark)


if __name__ == "__main__":
    main()
