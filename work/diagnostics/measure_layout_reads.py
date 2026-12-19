"""Read retained compaction snapshots and Job 16 tables without changing Iceberg."""
import argparse
import json
import re
import sys
import time
from pathlib import Path
from statistics import median
from urllib.parse import urlsplit
from urllib.request import urlopen
from uuid import uuid4

WORK = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORK))

from common.spark_results import bounded_rows
REPORT = "lake.curated.fact_promotion_performance"
TRIAL = "lake.compression_trial"
CODECS = ("snappy", "zstd")


def api(base, path):
    with urlopen(base + path, timeout=10) as response:
        return json.load(response)


def input_bytes(base, group):
    # Count a completed stage once even when several adaptive jobs reference it.
    for _ in range(20):
        jobs = [j for j in api(base, "/jobs") if j.get("jobGroup") == group]
        if jobs and all(j["status"] == "SUCCEEDED" for j in jobs):
            ids = {i for j in jobs for i in j["stageIds"]}
            stages = [s for s in api(base, "/stages?status=complete")
                      if s["stageId"] in ids and s["status"] == "COMPLETE"]
            if stages and {s["stageId"] for s in stages} == ids:
                if len(stages) != len(ids):
                    raise RuntimeError("Ambiguous stage attempts. Repeat the measurement.")
                return sum(s["inputBytes"] for s in stages)
        time.sleep(0.25)
    raise RuntimeError("Incomplete Spark UI metrics. No input-byte estimate was substituted.")


def compare(sc, base, label, queries):
    values = {name: [] for name in queries}
    expected = None
    names = list(queries)
    for index in range(4):
        for name in (names if index % 2 == 0 else names[::-1]):
            group = uuid4().hex
            sc.setJobGroup(group, f"{label} {name} {index}")
            try:
                start = time.perf_counter()
                rows = bounded_rows(queries[name](), 2048)
                elapsed = time.perf_counter() - start
            finally:
                sc.setLocalProperty("spark.jobGroup.id", None)
                sc.setLocalProperty("spark.job.description", None)
            if not rows or (expected is not None and rows != expected):
                raise RuntimeError(f"Empty or unequal results for {label} {name}")
            expected = rows
            if index:
                values[name].append((elapsed, input_bytes(base, group)))
    for name, runs in values.items():
        seconds, sizes = zip(*runs)
        print(f"{label} {name} rows={len(expected)} median_seconds={median(seconds):.3f} "
              f"median_input_bytes={median(sizes)} runs={runs}", flush=True)


def compression_tables(spark, suffix):
    found = {}
    for row in bounded_rows(spark.sql(f"SHOW TABLES IN {TRIAL}"), 512):
        match = re.fullmatch(r"clickstream_(snappy|zstd)_([0-9a-f]{12})", row.tableName)
        if match:
            found.setdefault(match[2], {})[match[1]] = TRIAL + "." + row.tableName
    pairs = {k: v for k, v in found.items() if set(v) == set(CODECS)}
    if not pairs:
        print("No paired Job 16 tables remain. Compression measurement skipped.")
        return {}
    if suffix is None and len(pairs) == 1:
        suffix = next(iter(pairs))
    if suffix not in pairs:
        raise ValueError(f"Choose --pair from these Job 16 suffixes: {sorted(pairs)}")
    return pairs[suffix]


def measure(spark, guard, args, current_snapshot):
    sc = spark.sparkContext
    if not sc.uiWebUrl:
        raise RuntimeError("Enable the local Spark UI for input counters.")
    port = urlsplit(sc.uiWebUrl).port
    base = f"http://127.0.0.1:{port}/api/v1/applications/{sc.applicationId}"
    print("APPLICATION", sc.applicationId)
    tables = {}
    if not args.compaction_only:
        if "compression_trial" in {r[0] for r in bounded_rows(spark.sql("SHOW NAMESPACES IN lake"), 128)}:
            tables = compression_tables(spark, args.pair)
        else:
            print("No Job 16 namespace. Compression measurement skipped.")
    heads = guard.watch([REPORT, *tables.values()], lambda t: current_snapshot(spark, t))
    evidence = WORK / "evidence" / "maintenance_449da64003144554a97d1cafeee9f994.json"
    doc = json.loads(evidence.read_bytes())
    if (doc["action"], doc["status"], doc["table"]) != ("compact", "SUCCESS", REPORT):
        raise ValueError("Expected the successful promotion compaction record")
    versions = {"before": int(doc["before"][REPORT]["main"]), "after": int(doc["after"]["main"])}
    if versions["before"] == versions["after"]:
        raise ValueError("Expected distinct compaction snapshots")
    print("COMPACTION", versions)
    for name, state in [("before", doc["before"][REPORT]), ("after", doc["after"])]:
        print(name, state["file_stats"])
    compare(sc, base, "promotion_report", {
        name: lambda sid=sid: spark.read.option("versionAsOf", str(sid)).table(REPORT).orderBy("promo_code")
        for name, sid in versions.items()
    })
    if tables:
        for codec, table in tables.items():
            props = {r.key: r.value for r in bounded_rows(spark.sql(f"SHOW TBLPROPERTIES {table}"), 256)}
            if props.get("write.parquet.compression-codec") != codec:
                raise ValueError(f"Unexpected codec for {table}")
            stats = spark.sql(f"SELECT count(*) AS files, sum(record_count) AS records, "
                              f"sum(file_size_in_bytes) AS bytes FROM {table}.files WHERE content=0").first()
            print(table, heads[table], stats)
            if stats.records != 16351581:
                raise ValueError("Expected the original three-month experiment population")
        period = "event_date >= DATE '2026-07-03' AND event_date < DATE '2026-10-01'"
        phones = " AND category = 'Phones and Accessories'"
        for label, where in [("90d_all", period), ("90d_phones", period + phones),
                             ("1d_phones", "event_date = DATE '2026-09-30'" + phones)]:
            compare(sc, base, label, {
                codec: lambda t=t: spark.sql(
                    f"SELECT event_date, category, count_if(event_type='page_view') AS views, "
                    f"count_if(event_type='cart_add') AS carts, count_if(event_type='purchase') AS buys "
                    f"FROM {t} WHERE {where} GROUP BY event_date, category ORDER BY event_date, category")
                for codec, t in tables.items()
            })
    guard.finish()
    print("SNAPSHOTS_STABLE", "BOTH_CHECKED" if tables else "COMPACTION_ONLY")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    options = parser.add_mutually_exclusive_group()
    options.add_argument("--pair", help="Shared 12-character Job 16 table suffix")
    options.add_argument("--compaction-only", action="store_true")
    args = parser.parse_args()
    from common.iceberg_checks import current_snapshot, require_warehouse
    from common.spark_session import build_spark_session
    from common.write_guard import pipeline_access
    with pipeline_access("layout_reads_" + uuid4().hex, read_only=True) as guard:
        spark = build_spark_session("05A retained layout measurements")
        try:
            require_warehouse(spark)
            measure(spark, guard, args, current_snapshot)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
