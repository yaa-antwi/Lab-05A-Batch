"""One-time, read-only check of the supplied cohort_1 history, before new writes.

Place in work/diagnostics. Run with spark-submit in the lab Spark container.
Only writes a JSON evidence file under work/evidence. It does not pin snapshots.
The constants are observations from the 17 December build, not production rules.
"""
import json
import os
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

WORK = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORK))

from common.spark_results import bounded_rows
ROOT = Path("/home/jovyan/data/history")
NS = "lake.curated."
EXPECTED = {
    "fact_clickstream_event": 107493310,
    "fact_order_line_original": 5310290,
    "fact_order_line_corrected": 5089479,
    "finance_correction_audit": 1891,
    "dim_product": 1200,
    "dim_promotion": 74,
    "source_reconciliation_counts": 56,
    "source_exceptions": 430078,
    "fact_promotion_performance": 74,
}
RAW = {"legacy_clickstream": 35338244, "platform_clickstream": 72585144,
       "legacy_orders": 1594772, "platform_orders": 3715518, "finance_corrections": 1891}
FINANCE = {"applied": 1884, "duplicate": 2, "unmatched": 5}


def check_inventory(root, manifest):
    """Detect new or missing files, even outside the readers' expected patterns."""
    if manifest["dataset_dir"] != str(root):
        raise ValueError("Source manifest is for a different dataset")
    paths = [Path(f["local_path"]) for f in manifest["files"]]
    if len(set(paths)) != len(paths) or len(paths) != 9254:
        raise ValueError("Expected 9,254 distinct event and order files for this reference run")
    found = {p for folder in ("clickstream", "orders")
             for p in (root / folder).rglob("*.parquet") if p.is_file()}
    extra, missing = found - set(paths), set(paths) - found
    if extra or missing:
        raise ValueError(f"Source manifest differs from disk. Added {sorted(map(str,extra))[:4]}, "
                         f"missing {sorted(map(str,missing))[:4]}. Investigate before Job 05.")
    return len(paths)


def calendar_counts(promos, revised):
    """Independent count for this cohort's same-day sales and full Black Fridays."""
    start, end = date(2024, 10, 1), date(2026, 10, 1)
    active = set(promos.values())
    by_weekday = [0] * 7
    for offset in range((end - start).days):
        day = start + timedelta(days=offset)
        seasonal = (day.month == 12 and day.day <= 24) or (day.month == 1 and day.day <= 10)
        cutover = date(2025, 7, 12) <= day <= date(2025, 7, 14)
        if day in active or (revised and (seasonal or cutover)):
            continue
        by_weekday[day.weekday()] += 1
    return {code: by_weekday[day.weekday()] for code, day in promos.items()}


def snapshot_ids(spark):
    ids = {}
    for name in EXPECTED:
        table = NS + name
        spark.catalog.refreshTable(table)
        rows = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").take(2)
        if len(rows) != 1 or rows[0][0] is None:
            raise ValueError(f"Missing current snapshot for {table}")
        ids[name] = str(rows[0][0])
    return ids


def inspect_history(spark, report):
    from common.source_readers import read_all_sources

    def check(key, actual, expected):
        report[key] = actual
        if actual != expected:
            report["issues"].append(f"{key} differs from the reference. Expected {expected}")

    report["spark_version"] = spark.version
    report["snapshots"] = snapshot_ids(spark)
    report["files"] = {}
    counts = {}
    for name in EXPECTED:
        table = NS + name
        files = spark.table(table + ".files")
        report["files"][name] = files.selectExpr(
            "count(*) AS file_count",
            "sum(file_size_in_bytes) AS total_bytes",
            "sum(CASE WHEN content = 0 THEN record_count ELSE 0 END) AS data_records",
        ).first().asDict()
        counts[name] = spark.table(table).count()
    check("curated_counts", counts, EXPECTED)
    totals = spark.sql(f"""SELECT source_name, SUM(row_count)
        FROM {NS}source_reconciliation_counts GROUP BY source_name""")
    check("accounted_rows", {r[0]: r[1] for r in bounded_rows(totals, 8)}, RAW)
    outcomes = spark.sql(f"""SELECT application_status, COUNT(*)
        FROM {NS}finance_correction_audit GROUP BY application_status""")
    check("finance_outcomes", {r[0]: r[1] for r in bounded_rows(outcomes, 3)}, FINANCE)
    corrected = spark.sql(f"""SELECT COUNT(*), COUNT(NULLIF(TRIM(finance_reason), ''))
        FROM {NS}fact_order_line_corrected WHERE finance_corrected""").first()
    check("corrected_lines_and_reasons", list(corrected), [1884, 1884])

    # Use date values to avoid Python timestamp conversion across time zones.
    reference = bounded_rows(spark.sql(f"""SELECT promo_code, CAST(starts_at_local AS DATE)
        FROM {NS}dim_promotion"""), 74)
    promos = {r[0]: r[1] for r in reference}
    results = bounded_rows(spark.sql(f"""SELECT promo_code, comparable_window_count
        FROM {NS}fact_promotion_performance"""), 74)
    stored = {r[0]: r[1] for r in results}
    if len(promos) != 74 or len(stored) != 74 or set(promos) != set(stored) or None in promos:
        raise ValueError("Expected the same 74 distinct non-null codes in both tables")
    original, revised = calendar_counts(promos, False), calendar_counts(promos, True)
    report["windows"] = {"stored_by_code": stored, "matches_job04": stored == original,
                         "matches_revised": stored == revised, "job04_total": sum(original.values()),
                         "revised_total": sum(revised.values()), "stored_total": sum(stored.values())}
    if stored != revised:
        report["issues"].append("Stored comparison counts differ from the proposed Jobs 05/06 calendar")
    manifest = json.loads((WORK / "indexes/source_file_manifest.json").read_text(encoding="utf-8"))
    report["manifest_file_count"] = check_inventory(ROOT, manifest)
    # Existing readers check Parquet footers and CSV headers before any actions.
    raw = read_all_sources(spark, ROOT)
    check("raw_rows", {name: raw[name].count() for name in RAW}, RAW)
    if snapshot_ids(spark) != report["snapshots"]:
        raise RuntimeError("Table heads moved during the check. Repeat with writers stopped.")


def main():
    from common.config import DATA_DIR
    from common.spark_session import build_spark_session

    if os.getenv("COHORT") != "cohort_1" or Path(DATA_DIR) != ROOT:
        raise ValueError("This check is specific to cohort_1 and the full history")
    now = datetime.now(timezone.utc)
    path = WORK / "evidence" / f"history_check_{now:%Y%m%dT%H%M%S%fZ}.json"
    path.parent.mkdir(exist_ok=True, parents=True)
    report = {"started_utc": now.isoformat(), "issues": [], "status": "ERROR"}
    spark = build_spark_session("KloudKart-05A-ReadOnlyHistoryCheck")
    try:
        inspect_history(spark, report)
        report["status"] = "REVIEW" if report["issues"] else "PASS"
    except Exception as exc:
        report["issues"].append(str(exc).splitlines()[0])
        raise
    finally:
        with path.open("x", encoding="utf-8") as out:
            json.dump(report, out, indent=2, default=str)
        print("EVIDENCE", path, "STATUS", report["status"], flush=True)
        for issue in report["issues"]:
            print(issue, flush=True)
        spark.stop()
    return 2 if report["issues"] else 0


if __name__ == "__main__":
    sys.exit(main())
