#!/usr/bin/env python3
"""05A maintenance. Preview all tables by default. Apply one action to one table
using an unchanged preview. Run with all unguarded writers stopped.
Expiry and orphan deletion are irreversible. Check rollback needs first.
"""
import argparse
import hashlib
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import unquote, urlsplit
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from common.spark_results import bounded_rows
from common.iceberg_checks import current_snapshot, require_warehouse
from common.write_guard import pipeline_access

EVIDENCE = ROOT / "evidence"
WAREHOUSE = Path("/home/jovyan/lake/warehouse")
TAG = "module_5b_baseline"
TABLES = tuple("lake.curated." + n for n in (
    "fact_clickstream_event", "fact_order_line_original", "fact_order_line_corrected",
    "finance_correction_audit", "dim_product", "dim_promotion",
    "source_reconciliation_counts", "source_exceptions", "fact_promotion_performance"))
DAYS = 7
KEEP = 5
FMT = "%Y-%m-%d %H:%M:%S"


def check(ok, message):
    if not ok:
        raise RuntimeError(message)


def inputs():
    raw = (EVIDENCE / "module_5b_baseline.json").read_bytes()
    doc = json.loads(raw)
    check(doc["warehouse"] == str(WAREHOUSE) and doc["reconciliation_status"] == "PASS"
          and set(doc["snapshots"]) == set(TABLES), "Invalid Job 09 evidence")
    targets = {t: str(doc["snapshots"][t]) for t in TABLES}
    check(all(v.isascii() and v.isdigit() and 0 < int(v) < 2**63
              for v in targets.values()), "Invalid baseline ID")
    return targets, hashlib.sha256(raw).hexdigest()


def local_path(uri):
    u = urlsplit(uri)
    check(u.scheme in ("", "file") and not u.netloc and not u.query and not u.fragment,
          f"Unexpected path {uri}")
    p = Path(unquote(u.path))
    check(p.is_absolute() and p.resolve() == p, f"Unsafe path {uri}")
    return p


def properties(s, t):
    return dict((r[0], r[1]) for r in bounded_rows(s.sql(f"SHOW TBLPROPERTIES {t}"), 256))


def references(s, t, target):
    s.catalog.refreshTable(t)
    refs = {r["name"]: r.asDict() for r in bounded_rows(s.table(t + ".refs"), 128)}
    tag = refs.get(TAG, {})
    check(tag.get("type", "").upper() == "TAG" and str(tag["snapshot_id"]) == target,
          f"Missing or conflicting 5B tag on {t}")
    props = properties(s, t)
    key, = [k for k in tag if k.startswith("max_ref") and "age" in k]
    age = tag[key] if tag[key] is not None else props.get("history.expire.max-ref-age-ms", 2**63-1)
    check(int(age) == 2**63-1, f"Finite tag retention on {t}")
    check(s.table(t + ".snapshots").where(f"snapshot_id = {int(target)}").take(1),
          f"Missing tagged snapshot on {t}")
    return refs, props


def call(s, t, procedure, options):
    name = t.removeprefix("lake.")
    sql = f"CALL lake.system.{procedure}(table => '{name}', {options})"
    return [r.asDict(recursive=True) for r in bounded_rows(s.sql(sql), 4096)]


def orphan_options(data, cutoff, dry):
    return (f"location => 'file:{data}', older_than => TIMESTAMP '{cutoff}', "
            f"dry_run => {str(dry).lower()}")


def inspect(s, t, target, cutoff):
    refs, props = references(s, t, target)
    location, = [r[1] for r in bounded_rows(s.sql(f"DESCRIBE TABLE EXTENDED {t}"), 256)
                 if r[0].strip() == "Location"]
    root = local_path(location)
    check(root == WAREHOUSE / "curated" / t.split(".")[-1], f"Unexpected location {root}")
    data = local_path(str(root / "data"))
    check(data.is_dir(), f"Missing data folder {data}")
    stats = s.sql(f"""SELECT count(*) AS files, coalesce(sum(file_size_in_bytes),0) AS bytes,
        count_if(file_size_in_bytes < 33554432) AS under_32_mib,
        coalesce(sum(record_count),0) AS physical_records
        FROM {t}.files WHERE content = 0""").first().asDict()
    history = bounded_rows(s.sql(f"""SELECT CAST(snapshot_id AS STRING) AS id,
        CAST(committed_at AS STRING) AS committed_at,
        committed_at < TIMESTAMP '{cutoff}' AS older
        FROM {t}.snapshots ORDER BY committed_at, snapshot_id"""), 1024)
    old = [r["id"] for r in history if r["older"]]
    candidates = call(s, t, "remove_orphan_files", orphan_options(data, cutoff, True))
    paths = sorted(r["orphan_file_location"] for r in candidates)
    for uri in paths:
        check(data in local_path(uri).parents, f"Candidate outside data folder: {uri}")
    state = dict(main=str(refs["main"]["snapshot_id"]), tag=target, data=str(data),
                 refs=refs, file_stats=stats, snapshots=[r.asDict() for r in history],
                 older_than_cutoff=old, orphan_candidates=paths,
                 retention={k:v for k,v in props.items() if k.startswith("history.expire.")})
    print(f"{t} files={stats['files']} under_32MiB={stats['under_32_mib']} "
          f"snapshots={len(history)} older={len(old)} orphan_candidates={len(paths)}")
    return state


def validate_action(action, state, t):
    if action == "expire":
        check(set(state["refs"]) == {"main", TAG}, "Review extra references first")
        policy = state["retention"]
        check(int(policy.get("history.expire.max-snapshot-age-ms", 0)) <= DAYS*86400000
              and int(policy.get("history.expire.min-snapshots-to-keep", 1)) <= KEEP,
              "Table policy requires longer retention")
        # Retain the user's earlier recovery point even if it is no longer main.
        previous = EVIDENCE / "2026-12-18_111009_historical_table_verification.json"
        doc = json.loads(previous.read_bytes())
        check(doc["status"] == "PASS" and doc["warehouse"] == str(WAREHOUSE)
              and doc["initial_snapshots"] == doc["final_snapshots"], "Invalid recovery evidence")
        original = str(doc["initial_snapshots"][t])
        check(original in {r["id"] for r in state["snapshots"]}, "Original snapshot missing")
        check(original not in state["older_than_cutoff"] or original in (state["tag"], state["main"]),
              "Earlier recovery point at risk. Preserve it separately before expiry.")
    if action == "orphans":
        check(all(local_path(uri).suffix == ".parquet" for uri in state["orphan_candidates"]),
              "Unexpected orphan file type. Review manually.")


def execute(s, guard, report, targets, preview):
    require_warehouse(s)
    s.conf.set("spark.sql.session.timeZone", "UTC")
    cutoff = report["cutoff_utc"]
    heads = guard.watch(TABLES, lambda t: current_snapshot(s, t))
    for t in TABLES:
        state = inspect(s, t, targets[t], cutoff)
        check(state["main"] == str(heads[t]), f"Main changed on {t}")
        report["before"][t] = state
    if preview is None:
        guard.finish()
        print("PREVIEW_ONLY=TRUE TAGS_VERIFIED=9")
        return
    t, action = report["table"], report["action"]
    before = report["before"][t]
    check(preview["before"] == report["before"], "Preview has changed. Review a fresh preview.")
    validate_action(action, before, t)
    proc, options = {
        "compact": ("rewrite_data_files", "strategy => 'binpack'"),
        "expire": ("expire_snapshots", f"older_than => TIMESTAMP '{cutoff}', retain_last => {KEEP}"),
        "orphans": ("remove_orphan_files", orphan_options(before["data"], cutoff, False))
    }[action]
    report["procedure"] = proc
    if action == "compact":
        report["rows_before"] = s.table(t).count()
    with guard.writing(t):
        report["result"] = call(s, t, proc, options)
    print("PROCEDURE_RESULT", report["result"])
    after = report["after"] = inspect(s, t, targets[t], cutoff)
    if action == "compact":
        report["rows_after"] = s.table(t).count()
        check(report["rows_before"] == report["rows_after"], "Row count changed")
    else:
        check(before["main"] == after["main"] and before["file_stats"] == after["file_stats"],
              "Unexpected change to current table")
    if action == "orphans":
        check(not after["orphan_candidates"], "Some cleanup candidates remain")
    for name in TABLES:
        references(s, name, targets[name])
    guard.finish()
    print("TAGS_VERIFIED=9")


def run(args, report):
    check(os.getenv("KK_TRIAL") != "1", "Unexpected trial mode")
    targets, digest = inputs()
    report["baseline_sha256"] = digest
    limit = (datetime.now(timezone.utc) - timedelta(days=DAYS)).replace(tzinfo=None)
    preview = None
    if args.apply:
        path = args.preview.resolve()
        check(path.parent == EVIDENCE.resolve(), "Use evidence from this project")
        preview = json.loads(path.read_bytes())
        check(preview["action"] == "preview" and preview["status"] == "SUCCESS"
              and preview["baseline_sha256"] == digest, "Invalid preview")
        limit_date = datetime.strptime(preview["cutoff_utc"], FMT)
        check(limit - timedelta(hours=24) <= limit_date <= limit, "Preview expired or unsafe cutoff")
        limit = limit_date
        report["preview"] = path.name
    report["cutoff_utc"] = limit.strftime(FMT)
    from common.spark_session import build_spark_session, stop_spark_session
    with pipeline_access(report["run_id"], read_only=not args.apply) as guard:
        spark = build_spark_session("05A-Iceberg-Maintenance")
        try:
            execute(spark, guard, report, targets, preview)
        finally:
            stop_spark_session(spark)


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--apply", choices=["compact","expire","orphans"])
    parser.add_argument("--table", choices=[t.split(".")[-1] for t in TABLES])
    parser.add_argument("--preview", type=Path)
    args = parser.parse_args()
    if len({bool(args.apply), bool(args.table), bool(args.preview)}) != 1:
        parser.error("Supply --apply, --table and --preview together or omit all three")
    run_id = "maintenance_" + uuid4().hex
    output = EVIDENCE / (run_id + ".json")
    report = dict(run_id=run_id, action=args.apply or "preview", status="FAIL",
                  table="lake.curated."+args.table if args.table else None,
                  started_utc=datetime.now(timezone.utc).isoformat(), before={})
    print("RUN_ID="+run_id, flush=True)
    try:
        run(args, report)
        report["status"] = "SUCCESS"
    except BaseException as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        report["finished_utc"] = datetime.now(timezone.utc).isoformat()
        with output.open("x", encoding="utf-8") as f:
            json.dump(report, f, indent=2, default=str)
        print(f"EVIDENCE={output}")
        print("STATUS="+report["status"])


if __name__ == "__main__":
    main()
