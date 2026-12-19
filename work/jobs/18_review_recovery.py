"""Inspect a 05A incident. Only explicit restore or confirm modes change state."""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common.write_guard import CONTROL, _lock, confirm_restored
from common.iceberg_checks import current_snapshot, require_warehouse
from common.spark_session import build_spark_session, stop_spark_session

TABLES = tuple("lake.curated." + name for name in (
    "fact_clickstream_event", "fact_order_line_original", "fact_order_line_corrected",
    "finance_correction_audit", "dim_product", "dim_promotion",
    "source_reconciliation_counts", "source_exceptions", "fact_promotion_performance"))
PENDING = CONTROL / "pending.json"


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def pending():
    if not PENDING.exists():
        return None
    record = json.loads(PENDING.read_text(encoding="utf-8"))
    require(record["before"] and set(record["before"]) <= set(TABLES), "Unknown scope")
    return record


def review(spark, record):
    print("PENDING_RUN=", record["run_id"] if record else "none")
    if record:
        print("IN_FLIGHT=", record["in_flight"])
    for table in TABLES:
        head = current_snapshot(spark, table)
        before = record["before"].get(table, "unwatched") if record else "unknown"
        observed = record["observed_after"].get(table) if record else None
        print(table, "before=", before, "observed_after=", observed, "main=", head, flush=True)
        if head is None:
            continue
        spark.sql(f"SELECT name, type, snapshot_id FROM {table}.refs").show(truncate=False)
        spark.sql(f"""
            SELECT h.made_current_at, h.snapshot_id, h.parent_id, h.is_current_ancestor,
                   s.operation, s.summary['kk_run_id'] AS writer
            FROM {table}.history h LEFT JOIN {table}.snapshots s
              ON h.snapshot_id = s.snapshot_id
            ORDER BY h.made_current_at DESC LIMIT 5
        """).show(truncate=False)


def restore(spark, record, args):
    table, expected, target = args.restore
    require(table in TABLES and table in record["before"], "Table outside incident scope")
    require(expected.isdecimal() and target.isdecimal() and target != expected, "Invalid IDs")
    require(record["before"][table] == target, "Target differs from pre-run snapshot")
    observed = record["observed_after"].get(table)
    require(observed == expected or (observed is None and record["in_flight"] == table),
            "Unexpected write or unrecorded table")
    require(current_snapshot(spark, table) == expected, "Main moved since review")
    rows = spark.sql(f"""
        SELECT parent_id, summary['kk_run_id'] AS writer
        FROM {table}.snapshots WHERE snapshot_id = {int(expected)}
    """).collect()
    require(len(rows) == 1 and rows[0].writer == args.run_id
            and str(rows[0].parent_id) == target, "Unverified writer or intervening snapshots")
    spark.read.option("versionAsOf", target).table(table).limit(1).collect()
    require(current_snapshot(spark, table) == expected, "Main changed during review")
    spark.sql(f"CALL lake.system.rollback_to_snapshot('curated.{table.split('.')[-1]}', {int(target)})").show()
    require(current_snapshot(spark, table) == target, "Rollback not confirmed")
    print("RESTORED_TABLE=", table, "MAIN=", target, "PENDING_RETAINED=True")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id")
    actions = parser.add_mutually_exclusive_group()
    actions.add_argument("--restore", nargs=3, metavar=("TABLE", "CURRENT", "ORIGINAL"))
    actions.add_argument("--confirm", action="store_true")
    args = parser.parse_args()
    if bool(args.run_id) != bool(args.restore or args.confirm):
        parser.error("Use --run-id only with --restore or --confirm")
    spark = build_spark_session("05A-Recovery-Review")
    try:
        require_warehouse(spark)
        print("CONTROL=", CONTROL, "WAREHOUSE=", spark.conf.get("spark.sql.catalog.lake.warehouse"))
        if args.confirm:
            # confirm_restored takes the exclusive lock itself. Never nest locks.
            require(pending() is not None, "No incident to confirm")
            def checked_head(table):
                require(table in TABLES, "Unknown table")
                return current_snapshot(spark, table)
            confirm_restored(args.run_id, checked_head, folder=CONTROL)
            print("ORIGINAL_HEADS_CONFIRMED=", args.run_id)
            return
        # Normal pipeline_access rejects pending publications. Take the same
        # nonblocking lock directly for incident inspection or one recovery.
        with _lock(CONTROL, read_only=not args.restore):
            record = pending()
            if args.restore:
                require(record and record["run_id"] == args.run_id, "No matching pending run")
                restore(spark, record, args)
            else:
                review(spark, record)
    finally:
        stop_spark_session(spark)


if __name__ == "__main__":
    main()
