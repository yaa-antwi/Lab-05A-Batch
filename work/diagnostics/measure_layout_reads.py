#!/usr/bin/env python3
"""Measure query runtime and input bytes for retained Iceberg layouts.

The diagnostic compares historical promotion report snapshots
and the experimental Snappy and Zstandard tables.

No Iceberg tables or snapshots are modified.
"""

import argparse
import json
import os
import re
import sys
import time

from datetime import datetime, timezone
from pathlib import Path
from statistics import median
from urllib.parse import urlsplit
from urllib.request import urlopen
from uuid import uuid4

WORK = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORK))

from common.iceberg_checks import (
    current_snapshot,
    require_warehouse,
)

from common.spark_results import bounded_rows

from common.spark_session import (
    build_spark_session,
    stop_spark_session,
)

from common.write_guard import pipeline_access


EVIDENCE = WORK / "evidence"

REPORT = "lake.curated.fact_promotion_performance"

TRIAL = "lake.compression_trial"

COMPRESSION_CONTROL = Path(
    "/home/jovyan/lake/05a-control/compression"
)

EXPECTED_EVENTS = 16_351_581
EXPECTED_PROMOTIONS = 74

CODECS = ("snappy", "zstd")

WARMUP_RUNS = 1
MEASURED_RUNS = 3

METRICS_TIMEOUT = 30

TAG = "module_5b_baseline"


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def parse_args():
    parser = argparse.ArgumentParser(
        description=__doc__,
        allow_abbrev=False,
    )

    parser.add_argument(
        "--maintenance-evidence",
        required=True,
        metavar="FILENAME",
        help="Successful promotion compaction evidence filename.",
    )

    options = parser.add_mutually_exclusive_group()

    options.add_argument(
        "--pair",
        help="Shared Job 16 compression table suffix.",
    )

    options.add_argument(
        "--compaction-only",
        action="store_true",
        help="Measure the promotion snapshots only.",
    )

    return parser.parse_args()


def validate_snapshot(value):
    value = str(value)

    check(
        value.isascii()
        and value.isdigit()
        and 0 < int(value) < 2**63,
        f"Invalid snapshot ID: {value}",
    )

    return value


def read_json(path):
    check(
        path.is_file() and not path.is_symlink(),
        f"Evidence unavailable: {path}",
    )

    return json.loads(
        path.read_text(encoding="utf-8-sig")
    )


def load_maintenance(filename):
    """Validate the selected compaction evidence."""

    check(
        bool(
            re.fullmatch(
                r"maintenance_[0-9a-f]{32}\.json",
                filename,
            )
        ),
        "Expected a maintenance evidence filename.",
    )

    document = read_json(EVIDENCE / filename)

    check(
        document["status"] == "SUCCESS"
        and document["action"] == "compact"
        and document["table"] == REPORT,
        "Expected successful promotion report compaction.",
    )

    check(
        document["rows_before"] == EXPECTED_PROMOTIONS
        and document["rows_after"] == EXPECTED_PROMOTIONS,
        "Unexpected promotion report population.",
    )

    before = document["before"][REPORT]
    after = document["after"]

    versions = {
        "before": validate_snapshot(before["main"]),
        "after": validate_snapshot(after["main"]),
    }

    check(
        versions["before"] != versions["after"],
        "Compaction snapshots must be different.",
    )

    return document, versions


def load_baseline():
    """Load the protected historical references."""

    baseline = read_json(
        EVIDENCE / "module_5b_baseline.json"
    )

    check(
        baseline["reconciliation_status"] == "PASS",
        "Historical reconciliation did not pass.",
    )

    check(
        baseline["warehouse"]
        == "/home/jovyan/lake/warehouse",
        "Unexpected historical warehouse.",
    )

    snapshots = baseline["snapshots"]

    expected = {
        "lake.curated.fact_clickstream_event",
        "lake.curated.fact_order_line_original",
        "lake.curated.fact_order_line_corrected",
        "lake.curated.finance_correction_audit",
        "lake.curated.dim_product",
        "lake.curated.dim_promotion",
        "lake.curated.source_reconciliation_counts",
        "lake.curated.source_exceptions",
        "lake.curated.fact_promotion_performance",
    }

    check(
        set(snapshots) == expected,
        "Unexpected historical baseline tables.",
    )

    return {
        table: validate_snapshot(snapshot)
        for table, snapshot in snapshots.items()
    }


def verify_tags(spark, snapshots):
    """Confirm that all nine protected tags remain unchanged."""

    for table, snapshot in snapshots.items():
        spark.catalog.refreshTable(table)

        rows = (
            spark.table(table + ".refs")
            .where(f"name = '{TAG}'")
            .select("type", "snapshot_id")
            .take(2)
        )

        check(
            len(rows) == 1
            and rows[0]["type"].upper() == "TAG"
            and str(rows[0]["snapshot_id"]) == snapshot,
            f"Missing or changed protected tag: {table}",
        )

    print(
        f"TAGS_VERIFIED={len(snapshots)}",
        flush=True,
    )


def api(base, path):
    """Read metrics from the current Spark application."""

    with urlopen(
        base + path,
        timeout=10,
    ) as response:
        return json.load(response)


def completed_stage_ids(base):
    """Capture stages that finished before the next query."""

    return {
        stage["stageId"]
        for stage in api(base, "/stages")
        if stage["status"] == "COMPLETE"
    }


def summarise(ids, stages, previous):
    """Count new completed stages and recognise skipped stages."""

    found = {}

    for stage in stages:
        stage_id = stage["stageId"]

        if stage_id not in ids:
            continue

        if (
            stage_id in found
            or stage["status"] == "FAILED"
            or stage["attemptId"] != 0
        ):
            raise RuntimeError(
                f"Ambiguous or retried stage {stage_id}"
            )

        found[stage_id] = stage

    if set(found) != ids:
        return None

    if any(
        stage["status"] not in ("COMPLETE", "SKIPPED")
        for stage in found.values()
    ):
        return None

    skipped = sorted(
        stage_id
        for stage_id in ids
        if found[stage_id]["status"] == "SKIPPED"
    )

    used = sorted(
        ids - set(skipped) - previous
    )

    if not used:
        return None

    sizes = [
        found[stage_id].get("inputBytes")
        for stage_id in used
    ]

    if any(
        type(size) is not int or size < 0
        for size in sizes
    ):
        return None

    return {
        "input_bytes": sum(sizes),
        "completed": used,
        "skipped": skipped,
        "reused": sorted(ids & previous),
    }


def input_bytes(base, group, previous):
    """Wait for complete Spark UI metrics for a single query."""

    deadline = time.monotonic() + METRICS_TIMEOUT

    last_state = {}

    while time.monotonic() < deadline:

        jobs = [
            job
            for job in api(base, "/jobs")
            if job.get("jobGroup") == group
        ]

        if not jobs:
            time.sleep(0.25)
            continue

        if any(job["status"] == "FAILED" for job in jobs):
            raise RuntimeError(
                f"Spark job failed for group {group}"
            )

        if not all(
            job["status"] == "SUCCEEDED"
            for job in jobs
        ):
            time.sleep(0.25)
            continue

        stage_ids = {
            stage_id
            for job in jobs
            for stage_id in job["stageIds"]
        }

        if not stage_ids:
            time.sleep(0.25)
            continue

        # Request all stage states.
        # Adaptive execution can leave skipped stages.
        stages = api(base, "/stages")

        last_state = {
            "job_ids": [
                job["jobId"]
                for job in jobs
            ],
            "expected_stage_ids": sorted(stage_ids),
            "stage_states": {
                str(stage["stageId"]): stage["status"]
                for stage in stages
                if stage["stageId"] in stage_ids
            },
        }

        result = summarise(
            stage_ids,
            stages,
            previous,
        )

        if result is not None:
            result["job_ids"] = last_state["job_ids"]
            return result

        time.sleep(0.25)

    raise RuntimeError(
        "Spark UI metrics remained incomplete after "
        f"{METRICS_TIMEOUT} seconds. "
        f"Observed state: {last_state}"
    )


def compare(
    sc,
    base,
    label,
    queries,
    expected_rows=None,
):
    """Measure runtime and input bytes for equivalent queries."""

    results = {
        name: []
        for name in queries
    }

    expected = None

    names = list(queries)

    total_runs = WARMUP_RUNS + MEASURED_RUNS

    for index in range(total_runs):

        order = (
            names
            if index % 2 == 0
            else names[::-1]
        )

        for name in order:

            group = uuid4().hex

            previous = completed_stage_ids(base)

            sc.setJobGroup(
                group,
                f"{label} {name} run {index}",
            )

            try:
                started = time.perf_counter()

                maximum = (
                    expected_rows
                    if expected_rows is not None
                    else 2048
                )

                rows = bounded_rows(
                    queries[name](),
                    maximum,
                )

                elapsed = (
                    time.perf_counter() - started
                )

            finally:
                sc.setLocalProperty(
                    "spark.jobGroup.id",
                    None,
                )

                sc.setLocalProperty(
                    "spark.job.description",
                    None,
                )

                sc.setLocalProperty(
                    "spark.job.interruptOnCancel",
                    None,
                )

            check(
                bool(rows),
                f"Empty query result: {label} {name}",
            )

            if expected_rows is not None:
                check(
                    len(rows) == expected_rows,
                    f"Unexpected row count: {label} {name}",
                )

            if expected is None:
                expected = rows
            else:
                check(
                    rows == expected,
                    f"Results differ: {label} {name}",
                )

            if index < WARMUP_RUNS:
                print(
                    f"WARMUP={label} "
                    f"LAYOUT={name} "
                    f"ROWS={len(rows)}",
                    flush=True,
                )
                continue

            metrics = input_bytes(
                base,
                group,
                previous,
            )

            results[name].append({
                "run": index,
                "seconds": elapsed,
                **metrics,
            })

            print(
                f"QUERY={label} "
                f"LAYOUT={name} "
                f"RUN={index} "
                f"SECONDS={elapsed:.3f} "
                f"INPUT_BYTES={metrics['input_bytes']} "
                f"COMPLETED={metrics['completed']} "
                f"SKIPPED={metrics['skipped']}",
                flush=True,
            )

    summary = {}

    for name, runs in results.items():

        check(
            len(runs) == MEASURED_RUNS,
            f"Incomplete measurements: {label} {name}",
        )

        durations = [
            run["seconds"]
            for run in runs
        ]

        sizes = [
            run["input_bytes"]
            for run in runs
        ]

        summary[name] = {
            "result_rows": len(expected),
            "warmup_runs": WARMUP_RUNS,
            "measured_runs": MEASURED_RUNS,
            "median_seconds": median(durations),
            "worst_seconds": max(durations),
            "median_input_bytes": median(sizes),
            "runs": runs,
        }

        print(
            f"QUERY={label} "
            f"LAYOUT={name} "
            f"ROWS={len(expected)} "
            f"MEDIAN_SECONDS={median(durations):.3f} "
            f"WORST_SECONDS={max(durations):.3f} "
            f"MEDIAN_INPUT_BYTES={median(sizes)}",
            flush=True,
        )

    return summary


def compression_tables(spark, suffix):
    """Find the selected pair of experimental compression tables."""

    namespaces = {
        row[0]
        for row in bounded_rows(
            spark.sql("SHOW NAMESPACES IN lake"),
            128,
        )
    }

    check(
        "compression_trial" in namespaces,
        "Compression experiment namespace unavailable.",
    )

    tables = bounded_rows(
        spark.sql(f"SHOW TABLES IN {TRIAL}"),
        512,
    )

    found = {}

    for row in tables:

        match = re.fullmatch(
            r"clickstream_(snappy|zstd)_([0-9a-f]{12})",
            row.tableName,
        )

        if match:
            codec = match.group(1)
            identifier = match.group(2)

            found.setdefault(identifier, {})[codec] = (
                TRIAL + "." + row.tableName
            )

    pairs = {
        identifier: tables
        for identifier, tables in found.items()
        if set(tables) == set(CODECS)
    }

    if suffix is not None:
        check(
            suffix in pairs,
            f"Requested pair unavailable. "
            f"Available pairs: {sorted(pairs)}",
        )

        return pairs[suffix]

    check(
        len(pairs) == 1,
        f"Select a compression pair using --pair. "
        f"Available pairs: {sorted(pairs)}",
    )

    return next(iter(pairs.values()))


def inspect_compression_table(spark, table, codec):
    """Confirm the original compression settings and population."""

    properties = {
        row.key: row.value
        for row in bounded_rows(
            spark.sql(f"SHOW TBLPROPERTIES {table}"),
            256,
        )
    }

    check(
        properties.get(
            "write.parquet.compression-codec"
        ) == codec,
        f"Unexpected compression codec: {table}",
    )

    stats = spark.sql(
        f"""
        SELECT
            count(*) AS files,
            sum(record_count) AS records,
            sum(file_size_in_bytes) AS bytes
        FROM {table}.files
        WHERE content = 0
        """
    ).first()

    check(
        stats["records"] == EXPECTED_EVENTS,
        f"Unexpected event population: {table}",
    )

    check(
        stats["files"] > 0,
        f"No data files found: {table}",
    )

    result = {
        "table": table,
        "files": stats["files"],
        "records": stats["records"],
        "bytes": stats["bytes"],
    }

    print(
        f"CODEC={codec} "
        f"FILES={result['files']} "
        f"RECORDS={result['records']} "
        f"BYTES={result['bytes']}",
        flush=True,
    )

    return result


def compression_query(
    spark,
    table,
    snapshot,
    predicate,
):
    """Calculate daily category totals against a pinned snapshot."""

    return spark.sql(
        f"""
        SELECT
            event_date,
            category,
            count_if(
                event_type = 'page_view'
            ) AS views,
            count_if(
                event_type = 'cart_add'
            ) AS carts,
            count_if(
                event_type = 'purchase'
            ) AS purchases
        FROM {table}
        VERSION AS OF {int(snapshot)}
        WHERE {predicate}
        GROUP BY
            event_date,
            category
        ORDER BY
            event_date,
            category
        """
    )


def measure_compaction(
    spark,
    base,
    versions,
    document,
    report,
):
    """Compare the promotion report before and after compaction."""

    report["compaction_snapshots"] = versions

    report["compaction_file_stats"] = {
        "before": document["before"][REPORT]["file_stats"],
        "after": document["after"]["file_stats"],
    }

    print(
        f"COMPACTION_BEFORE={versions['before']} "
        f"COMPACTION_AFTER={versions['after']}",
        flush=True,
    )

    queries = {
        name: (
            lambda sid=snapshot:
            spark.read
            .option("versionAsOf", sid)
            .table(REPORT)
            .orderBy("promo_code")
        )
        for name, snapshot in versions.items()
    }

    report["compaction_measurements"] = compare(
        spark.sparkContext,
        base,
        "promotion_report",
        queries,
        expected_rows=EXPECTED_PROMOTIONS,
    )

    print("COMPACTION_COMPARISON=PASS", flush=True)


def measure_compression(
    spark,
    base,
    tables,
    heads,
    report,
):
    """Compare the retained Snappy and Zstandard layouts."""

    report["compression_tables"] = {}
    report["compression_measurements"] = {}

    for codec in CODECS:
        table = tables[codec]

        stats = inspect_compression_table(
            spark,
            table,
            codec,
        )

        stats["snapshot"] = heads[table]

        report["compression_tables"][codec] = stats

    period = (
        "event_date >= DATE '2026-07-03' "
        "AND event_date < DATE '2026-10-01'"
    )

    phones = (
        " AND category = 'Phones and Accessories'"
    )

    predicates = {
        "90d_all": period,
        "90d_phones": period + phones,
        "1d_phones": (
            "event_date = DATE '2026-09-30'"
            + phones
        ),
    }

    for label, predicate in predicates.items():

        queries = {
            codec: (
                lambda t=table, p=predicate:
                compression_query(
                    spark,
                    t,
                    heads[t],
                    p,
                )
            )
            for codec, table in tables.items()
        }

        result = compare(
            spark.sparkContext,
            base,
            label,
            queries,
        )

        report["compression_measurements"][label] = (
            result
        )

    print("COMPRESSION_COMPARISON=PASS", flush=True)


def measure(
    spark,
    live_guard,
    trial_guard,
    args,
    report,
):
    """Measure retained layouts without publishing changes."""

    require_warehouse(spark)

    sc = spark.sparkContext

    check(
        bool(sc.uiWebUrl),
        "The local Spark UI must be enabled.",
    )

    port = urlsplit(sc.uiWebUrl).port

    check(
        port is not None,
        "Spark UI port unavailable.",
    )

    base = (
        f"http://127.0.0.1:{port}"
        f"/api/v1/applications/{sc.applicationId}"
    )

    report["spark_application_id"] = sc.applicationId
    report["spark_version"] = spark.version

    print(
        f"APPLICATION={sc.applicationId}",
        flush=True,
    )

    document, versions = load_maintenance(
        args.maintenance_evidence
    )

    snapshots = load_baseline()

    live_heads = live_guard.watch(
        list(snapshots),
        lambda table: current_snapshot(
            spark,
            table,
        ),
    )

    check(
        all(live_heads.values()),
        "One or more historical tables are missing.",
    )

    report["live_snapshots_before"] = live_heads

    verify_tags(spark, snapshots)

    tables = {}

    if not args.compaction_only:
        tables = compression_tables(
            spark,
            args.pair,
        )

    try:
        measure_compaction(
            spark,
            base,
            versions,
            document,
            report,
        )

        if tables:
            heads = trial_guard.watch(
                list(tables.values()),
                lambda table: current_snapshot(
                    spark,
                    table,
                ),
            )

            check(
                all(heads.values()),
                "Missing experimental snapshot.",
            )

            report["compression_snapshots"] = heads

            measure_compression(
                spark,
                base,
                tables,
                heads,
                report,
            )

            trial_guard.finish()

            report["compression_snapshots_stable"] = True

    finally:
        # Verify the live baseline even after a measurement error.
        verify_tags(spark, snapshots)

        live_guard.finish()

        report["tags_verified"] = len(snapshots)
        report["live_snapshots_stable"] = True
        report["protected_tags_stable"] = True

        print(
            "TAGS_VERIFIED=9 "
            "LIVE_SNAPSHOTS_STABLE=TRUE",
            flush=True,
        )

    report["measurement_scope"] = (
        "COMPACTION_AND_COMPRESSION"
        if tables
        else "COMPACTION_ONLY"
    )

    print(
        f"SCOPE={report['measurement_scope']}",
        flush=True,
    )


def main():
    args = parse_args()

    run_id = "layout_reads_" + uuid4().hex

    EVIDENCE.mkdir(
        parents=True,
        exist_ok=True,
    )

    output = EVIDENCE / f"{run_id}.json"

    report = {
        "run_id": run_id,
        "started_utc": utc_now(),
        "status": "FAIL",
        "maintenance_evidence": args.maintenance_evidence,
        "requested_pair": args.pair,
        "compaction_only": args.compaction_only,
        "live_snapshots_stable": False,
        "protected_tags_stable": False,
    }

    print(f"RUN_ID={run_id}", flush=True)

    try:
        check(
            os.getenv("KK_TRIAL") != "1",
            "The historical warehouse is required.",
        )

        with pipeline_access(
            run_id + "_source",
            read_only=True,
        ) as live_guard:

            with pipeline_access(
                run_id,
                read_only=True,
                folder=COMPRESSION_CONTROL,
            ) as trial_guard:

                spark = build_spark_session(
                    "05A-Retained-Layout-Measurements"
                )

                try:
                    measure(
                        spark,
                        live_guard,
                        trial_guard,
                        args,
                        report,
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