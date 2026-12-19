#!/usr/bin/env python3
"""Preview or create nine Iceberg tags from the Job 09 candidate.

Run inside the 05A Spark container. No historical rows are scanned or written.
An interrupted apply can leave some tags created and the guard pending.
Inspect pending.json and actual refs before using the project's recovery process.
Never delete the lock, replace a conflicting tag, or automatically approve 5B.
"""
import argparse
import hashlib
import json
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from common.spark_results import bounded_rows
from common.iceberg_checks import current_snapshot, require_warehouse
from common.write_guard import pipeline_access

EVIDENCE = ROOT / "evidence"
BASELINE = EVIDENCE / "module_5b_baseline.json"
WAREHOUSE = "/home/jovyan/lake/warehouse"
TAG = "module_5b_baseline"
MAX_AGE = 2**63 - 1
PROPERTY = "history.expire.max-ref-age-ms"
TABLES = tuple("lake.curated." + name for name in (
    "fact_clickstream_event", "fact_order_line_original",
    "fact_order_line_corrected", "finance_correction_audit",
    "dim_product", "dim_promotion", "source_reconciliation_counts",
    "source_exceptions", "fact_promotion_performance",
))


def require(ok, message):
    if not ok:
        raise ValueError(message)


def ids(mapping):
    require(isinstance(mapping, dict) and set(mapping) == set(TABLES),
            "Expected the nine curated tables")
    result = {}
    for table in TABLES:
        value = str(mapping[table])
        require(re.fullmatch(r"[1-9][0-9]{0,18}", value) and int(value) <= MAX_AGE,
                f"Invalid snapshot ID for {table}")
        result[table] = value
    return result


def load_candidate(report):
    raw = BASELINE.read_bytes()
    report["baseline_sha256"] = hashlib.sha256(raw).hexdigest()
    data = json.loads(raw)
    require(data["baseline_version"] == 1 and data["source_module"] == "05A"
            and data["target_module"] == "05B" and data["warehouse"] == WAREHOUSE
            and data["reconciliation_status"] == "PASS"
            and data["handover_status"] in ("PENDING_APPROVAL", "APPROVED"),
            "Unexpected Job 09 baseline or reconciliation status")
    targets = ids(data["snapshots"])
    # Job 09 ran on Windows. Resolve only the evidence filename inside Docker.
    name = data["evidence"]["handover_reconciliation"].replace("\\", "/").split("/")[-1]
    require(re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}_[0-9]{6}_[0-9]{6}_handover_reconciliation\.json", name),
            "Invalid Job 08 evidence filename")
    source = json.loads((EVIDENCE / name).read_bytes())
    require(source["status"] == "SUCCESS" and source["warehouse"] == WAREHOUSE
            and source["snapshots_stable"] is True
            and ids(source["candidate_snapshots"]) == targets
            and ids(source["final_snapshots"]) == targets,
            "Job 08 and Job 09 snapshot evidence disagree")
    report.update(targets=targets, reconciliation_file=name,
                  handover_status=data["handover_status"])
    return targets


def inspect(spark, table, target):
    spark.catalog.refreshTable(table)
    rows = bounded_rows(spark.sql(f"SELECT * FROM {table}.refs"), 128)
    refs = {r["name"]: r.asDict() for r in rows}
    require(len(rows) == len(refs) and "main" in refs, f"Invalid refs on {table}")
    require(spark.sql(f"SELECT snapshot_id FROM {table}.snapshots "
                      f"WHERE snapshot_id = {target}").take(1),
            f"Missing candidate snapshot {target} on {table}")
    props = {r[0]: r[1] for r in bounded_rows(spark.sql(f"SHOW TBLPROPERTIES {table}"), 256)}
    age = int(props.get(PROPERTY, MAX_AGE))
    ref = refs.get(TAG)
    if ref is not None:
        require(ref["type"].upper() == "TAG" and str(ref["snapshot_id"]) == target,
                f"Conflicting reference on {table}. No replacement allowed.")
        keys = [key for key in ref if key.startswith("max_ref") and "age" in key]
        require(len(keys) == 1, f"Cannot determine tag retention on {table}")
        if ref[keys[0]] is not None:
            age = int(ref[keys[0]])
    require(age == MAX_AGE, f"Finite reference retention on {table}: {age} ms")
    return {"main": str(refs["main"]["snapshot_id"]), "target": target,
            "tag": ref, "effective_max_ref_age_ms": age,
            "action": "KEEP" if ref else "CREATE"}


def protect(spark, guard, report):
    targets = report["targets"]
    require_warehouse(spark)
    heads = guard.watch(TABLES, lambda t: current_snapshot(spark, t))
    plan = report["preflight"] = {}
    for table, target in targets.items():
        state = plan[table] = inspect(spark, table, target)
        require(state["main"] == str(heads[table]), f"Main changed on {table}")
        print(f"{state['action']} {table} target={target} main={state['main']}")
    print("PREFLIGHT=PASS TABLES=9")
    if report["apply"]:
        verified = report["verified"] = {}
        for table, target in targets.items():
            if plan[table]["action"] == "CREATE":
                with guard.writing(table):
                    spark.sql(f"ALTER TABLE {table} CREATE TAG {TAG} "
                              f"AS OF VERSION {target}")
                    report["created"].append(table)
                    check = inspect(spark, table, target)
                    require(check["tag"] and check["main"] == plan[table]["main"],
                            f"Tag readback failed or main changed on {table}")
        for table, target in targets.items():
            state = verified[table] = inspect(spark, table, target)
            require(state["tag"] and state["main"] == plan[table]["main"],
                    f"Final tag or main mismatch on {table}")
    guard.finish()
    if report["apply"]:
        print("TAGS_VERIFIED=9 MAIN_SNAPSHOTS_UNCHANGED=TRUE")
    else:
        print("PREVIEW_ONLY=TRUE NO_TAGS_CREATED=TRUE")


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--apply", action="store_true", help="Create missing tags")
    args = parser.parse_args()
    run_id = "protect_5b_" + uuid4().hex
    report = dict(run_id=run_id, started_at=datetime.now(timezone.utc).isoformat(),
                  apply=args.apply, tag=TAG, status="FAIL", created=[])
    EVIDENCE.mkdir(exist_ok=True)
    output = EVIDENCE / (run_id + ".json")
    try:
        require(os.getenv("KK_TRIAL") != "1", "Trial mode is unsupported")
        load_candidate(report)
        print(f"RUN_ID={run_id} APPLY={args.apply} TAG={TAG}", flush=True)
        from common.spark_session import build_spark_session, stop_spark_session
        with pipeline_access(run_id, read_only=not args.apply) as guard:
            spark = build_spark_session("05A-Protect-5B-Baseline")
            try:
                protect(spark, guard, report)
            finally:
                stop_spark_session(spark)
        report["status"] = "SUCCESS"
    except BaseException as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        with output.open("x", encoding="utf-8") as stream:
            json.dump(report, stream, indent=2, default=str)
        print(f"EVIDENCE={output}")
        print(f"STATUS={report['status']}")


if __name__ == "__main__":
    main()
