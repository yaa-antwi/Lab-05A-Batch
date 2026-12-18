#!/usr/bin/env python3
"""Stage 2 of the 05A review. Inspect the local Hadoop Iceberg catalog only.

No ALTER, data writes, expiration or cleanup. Retained metadata can be incomplete.
A successful inspection is not proof that a requested migration took place.
"""
import argparse
import gzip
import json
import os
import re
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit, unquote
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from common.write_guard import pipeline_access
from common.iceberg_checks import require_warehouse, current_snapshot

WAREHOUSE = Path("/home/jovyan/lake/warehouse")
EVIDENCE = ROOT / "evidence"
TAG = "module_5b_baseline"
NS = "lake.curated."
ORDERS = "fact_order_line_corrected"
AUDIT = "finance_correction_audit"
MONTHS = {
    "fact_clickstream_event": "event_month",
    "fact_order_line_original": "order_month",
    ORDERS: "order_month",
    AUDIT: "affected_order_month",
    "source_reconciliation_counts": "business_month",
    "source_exceptions": "business_month",
}
TABLES = [NS+n for n in (*MONTHS, "dim_product", "dim_promotion", "fact_promotion_performance")]


def require(ok, message):
    if not ok:
        raise ValueError(message)


def metadata_path(name, uri):
    # HadoopCatalog uses monotonically numbered vN metadata files.
    u = urlsplit(uri)
    path = Path(unquote(u.path)).resolve()
    match = re.fullmatch(r"v([0-9]+)(?:[.]gz)?[.]metadata[.]json(?:[.]gz)?", path.name)
    require(u.scheme in ("", "file") and not u.netloc and match
            and path.parent == WAREHOUSE / "curated" / name / "metadata",
            f"Unexpected Hadoop metadata path for {name}: {uri}")
    return int(match[1]), path


def versions(s, name):
    rows = s.table(NS + name + ".metadata_log_entries").select("file").collect()
    paths = sorted(metadata_path(name, r[0]) for r in rows)
    require(paths and len({v for v,_ in paths}) == len(paths), f"Ambiguous metadata for {name}")
    return paths


def history(paths, main):
    timeline, unavailable = [], []
    last = None
    for version, path in paths:
        try:
            opener = gzip.open if ".gz" in path.suffixes else open
            with opener(path, "rt", encoding="utf-8") as f:
                doc = json.load(f)
        except FileNotFoundError:
            if version == paths[-1][0]:
                raise
            unavailable.append(version)
            continue
        if last:
            require(doc["table-uuid"] == last["table-uuid"], "Table identity changed")
        sid, pid = doc["current-schema-id"], doc["default-spec-id"]
        schema = next(x for x in doc["schemas"] if x["schema-id"] == sid)
        fields = {x["name"]: x["id"] for x in schema["fields"]}
        timeline.append(dict(version=version, schema_id=sid, spec_id=pid,
                             updated_utc=datetime.fromtimestamp(doc["last-updated-ms"]/1000, timezone.utc).isoformat(),
                             reason_id=fields.get("finance_reason"),
                             snapshot=str(doc.get("current-snapshot-id"))))
        last = doc
    require(timeline[-1]["snapshot"] == str(main), "Metadata and main snapshot disagree")
    return dict(uuid=last["table-uuid"], timeline=timeline, missing_versions=unavailable,
                starts_at_v1=timeline[0]["version"]==1,
                schemas=last["schemas"], specs=last["partition-specs"],
                sort_orders=last.get("sort-orders",[]), sort_id=last.get("default-sort-order-id"),
                current_fields=fields, schema_id=sid, spec_id=pid)


def reason_history(timeline):
    for i, row in enumerate(timeline):
        if row["reason_id"] is None:
            continue
        if i == 0:
            kind = "PRESENT_AT_V1" if row["version"] == 1 else "ALREADY_IN_EARLIEST_RETAINED"
        elif timeline[i-1]["version"] + 1 == row["version"]:
            kind = "ABSENT_THEN_PRESENT"
        else:
            kind = "FIRST_SEEN_AFTER_GAP"
        return dict(observation=kind, first_seen=row, previous=timeline[i-1] if i else None)
    return dict(observation="NOT_SEEN")


def check_month(info, month, live_ids, file_fields):
    used = set(live_ids) | {info["spec_id"]}
    specs = {x["spec-id"]:x["fields"] for x in info["specs"]}
    source = info["current_fields"].get(month)
    return bool(source and month in file_fields and all(
        any(f["name"]==month and f["transform"]=="identity" and f["source-id"]==source
            for f in specs.get(i,[])) for i in used))


def inspect_layout(s, name, main):
    table = NS + name
    info = history(versions(s,name), main)
    files = s.table(table+".files")
    fields = files.schema["partition"].dataType.names if "partition" in files.columns else []
    group = "spec_id, content" + (", partition" if fields else "")
    stats = s.sql(f"""SELECT {group}, count(*) AS files, sum(file_size_in_bytes) AS bytes,
        min(file_size_in_bytes) AS smallest, max(file_size_in_bytes) AS largest
        FROM {table}.files GROUP BY {group}""").collect()
    info["file_groups"] = [r.asDict(recursive=True) for r in stats]
    live = sorted({r["spec_id"] for r in stats})
    month = MONTHS[name]
    ok = check_month(info, month, live, fields)
    info.update(month_field=month, month_field_ok=ok, live_spec_ids=live)
    active = next(x for x in info["specs"] if x["spec-id"]==info["spec_id"])
    layout = [(f["name"],f["transform"]) for f in active["fields"]]
    print(f"{name} SCHEMAS={len(info['schemas'])} SPECS={len(info['specs'])} "
          f"ACTIVE_SPEC={info['spec_id']} LIVE_SPECS={live} PARTITIONS={layout} "
          f"DATA_FILES={sum(r['files'] for r in stats if r['content']==0)} MONTH_FIELD_OK={ok}")
    return info


def check_tags(s, expected):
    for table in TABLES:
        s.catalog.refreshTable(table)
        rows = s.table(table+".refs").where(f"name = '{TAG}'").collect()
        require(len(rows)==1 and rows[0]["type"].upper()=="TAG"
                and str(rows[0]["snapshot_id"])==expected[table],
                f"Missing or changed 5B tag on {table}")


def finance(s, heads):
    from pyspark.sql import functions as F
    def read(name):
        t = NS + name
        return s.read.option("versionAsOf", str(heads[t])).table(t)
    lines, audit = read(ORDERS), read(AUDIT)
    if "finance_reason" not in lines.columns:
        return dict(passed=False, issue="finance_reason absent")
    flag = F.col("finance_corrected")
    reason = F.trim(F.col("finance_reason"))
    def count_if(expr):
        return F.count(F.when(expr,1))
    result = lines.agg(
        count_if(flag).alias("corrected"),
        count_if(flag & F.col("finance_reason").isNull()).alias("missing_reason"),
        count_if(flag & (reason=="")).alias("blank_reason"),
        count_if((~flag) & (reason!="")).alias("unexpected_reason"),
        count_if(flag.isNull()).alias("missing_flag")).first().asDict()
    # Collect only the small set of changed lines and audit instructions.
    # Keep identifiers out of the saved report.
    observed = lines.where(flag).select("order_id","line_no",reason,"discount_ghs","source_system").limit(1885).collect()
    instructions = audit.select("order_id","line_no",F.trim("reason"),"correct_discount_ghs",
                                "application_status").limit(1892).collect()
    statuses = Counter(r[4] for r in instructions)
    expected = Counter(tuple(r[:4]) for r in instructions if r[4]=="applied")
    actual = Counter(tuple(r[:4]) for r in observed)
    result.update(audit_counts=dict(statuses), applied_missing_or_different=sum((expected-actual).values()),
                  corrected_missing_or_different=sum((actual-expected).values()),
                  corrected_key_count=len({tuple(r[:2]) for r in observed}),
                  non_platform=sum(r[4]!="platform" for r in observed))
    result["passed"] = (result["corrected"]==result["corrected_key_count"]==1884
                        and statuses=={"applied":1884,"duplicate":2,"unmatched":5}
                        and actual==expected and not any(result[k] for k in
                        ("missing_reason","blank_reason","unexpected_reason","missing_flag","non_platform")))
    return result


def inspect(s, guard, report):
    require_warehouse(s)
    doc = json.loads((EVIDENCE/"module_5b_baseline.json").read_bytes())
    require(doc["warehouse"]==str(WAREHOUSE) and doc["reconciliation_status"]=="PASS"
            and set(doc["snapshots"])==set(TABLES), "Invalid Job 09 baseline")
    tags = {t:str(doc["snapshots"][t]) for t in TABLES}
    heads = guard.watch(TABLES, lambda t:current_snapshot(s,t))
    require(all(heads.values()), "Missing main snapshot")
    report.update(main_snapshots=heads, expected_tags=tags, layouts={})
    check_tags(s,tags)
    for name in MONTHS:
        report["layouts"][name] = inspect_layout(s,name,heads[NS+name])
    info = report["layouts"][ORDERS]
    evidence = report["reason_history"] = reason_history(info["timeline"])
    print("FINANCE_REASON_HISTORY",evidence)
    print("CURRENT_REASON_FIELD_ID",info["current_fields"].get("finance_reason"))
    result = report["finance"] = finance(s,heads)
    print("FINANCE",result)
    check_tags(s,tags)
    for name, layout in report["layouts"].items():
        require(versions(s,name)[-1][0]==layout["timeline"][-1]["version"],
                f"Metadata changed during inspection on {name}")
    guard.finish()
    report["tags_verified"] = len(tags)
    report["month_fields_ok"] = all(x["month_field_ok"] for x in report["layouts"].values())
    print("TAGS_VERIFIED=9 MAIN_SNAPSHOTS_STABLE=TRUE")
    print("MONTH_FIELDS_OK="+str(report["month_fields_ok"]))
    report["status"] = "SUCCESS" if result["passed"] and report["month_fields_ok"] else "REVIEW"


def main():
    parser = argparse.ArgumentParser(description=__doc__,allow_abbrev=False)
    parser.add_argument("--inspect",action="store_true",required=True)
    parser.parse_args()
    run = "evolution_inspect_"+uuid4().hex
    report = dict(run_id=run,status="FAIL",started_utc=datetime.now(timezone.utc).isoformat())
    EVIDENCE.mkdir(exist_ok=True)
    output = EVIDENCE/(run+".json")
    try:
        require(os.getenv("KK_TRIAL")!="1","Trial mode is unsupported")
        from common.spark_session import build_spark_session,stop_spark_session
        with pipeline_access(run,read_only=True) as guard:
            s = build_spark_session("05A-Evolution-Inspection")
            try:
                inspect(s,guard,report)
            finally:
                stop_spark_session(s)
    except BaseException as exc:
        report.update(status="FAIL",error=str(exc))
        raise
    finally:
        report["finished_utc"] = datetime.now(timezone.utc).isoformat()
        with output.open("x",encoding="utf-8") as stream:
            json.dump(report,stream,indent=2,default=str)
        print("EVIDENCE="+str(output))
        print("STATUS="+report["status"])
    return 0 if report["status"]=="SUCCESS" else 2


if __name__=="__main__":
    sys.exit(main())
