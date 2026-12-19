#!/usr/bin/env python3
"""Inspect curated Iceberg tables and test isolated table evolution.

Inspection:
    --inspect

Experiment:
    --experiment

The experiment never modifies live curated tables or their protected tags.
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
from statistics import median
from time import perf_counter
from urllib.parse import urlsplit, unquote
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from common.write_guard import pipeline_access
from common.iceberg_checks import (
    require_warehouse,
    current_snapshot,
)
from common.spark_session import (
    build_spark_session,
    stop_spark_session,
)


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

TABLES = [
    NS + name
    for name in (
        *MONTHS,
        "dim_product",
        "dim_promotion",
        "fact_promotion_performance",
    )
]

EXPERIMENT_NS = "lake.evolution_trial"

EXPERIMENT_CONTROL = Path(
    "/home/jovyan/lake/05a-control/evolution"
)

EXPERIMENT_SOURCE = NS + "fact_clickstream_event"

EXPERIMENT_MONTHS = (
    "2026-07",
    "2026-08",
    "2026-09",
)

REPLACEMENT_MONTH = "2026-08"

COMPRESSION = "zstd"

WARMUP_RUNS = 1
MEASURED_RUNS = 3


def require(ok, message):
    if not ok:
        raise ValueError(message)


# ---------------------------------------------------------
# Existing metadata inspection
# ---------------------------------------------------------

def metadata_path(name, uri):

    parsed = urlsplit(uri)
    path = Path(unquote(parsed.path)).resolve()

    match = re.fullmatch(
        r"v([0-9]+)(?:[.]gz)?[.]metadata[.]json(?:[.]gz)?",
        path.name,
    )

    require(
        parsed.scheme in ("", "file")
        and not parsed.netloc
        and match
        and path.parent
        == WAREHOUSE / "curated" / name / "metadata",
        f"Unexpected Hadoop metadata path for {name}: {uri}",
    )

    return int(match[1]), path


def versions(s, name):

    rows = (
        s.table(NS + name + ".metadata_log_entries")
        .select("file")
        .collect()
    )

    paths = sorted(
        metadata_path(name, row[0])
        for row in rows
    )

    require(
        paths
        and len({version for version, _ in paths}) == len(paths),
        f"Ambiguous metadata for {name}",
    )

    return paths


def history(paths, main):

    timeline = []
    unavailable = []
    last = None

    for version, path in paths:

        try:
            opener = (
                gzip.open
                if ".gz" in path.suffixes
                else open
            )

            with opener(path, "rt", encoding="utf-8") as stream:
                doc = json.load(stream)

        except FileNotFoundError:

            if version == paths[-1][0]:
                raise

            unavailable.append(version)
            continue

        if last:
            require(
                doc["table-uuid"] == last["table-uuid"],
                "Table identity changed",
            )

        schema_id = doc["current-schema-id"]
        spec_id = doc["default-spec-id"]

        schema = next(
            item
            for item in doc["schemas"]
            if item["schema-id"] == schema_id
        )

        fields = {
            item["name"]: item["id"]
            for item in schema["fields"]
        }

        timeline.append(
            {
                "version": version,
                "schema_id": schema_id,
                "spec_id": spec_id,
                "updated_utc": datetime.fromtimestamp(
                    doc["last-updated-ms"] / 1000,
                    timezone.utc,
                ).isoformat(),
                "reason_id": fields.get("finance_reason"),
                "snapshot": str(
                    doc.get("current-snapshot-id")
                ),
            }
        )

        last = doc

    require(
        timeline[-1]["snapshot"] == str(main),
        "Metadata and main snapshot disagree",
    )

    return {
        "uuid": last["table-uuid"],
        "timeline": timeline,
        "missing_versions": unavailable,
        "starts_at_v1": timeline[0]["version"] == 1,
        "schemas": last["schemas"],
        "specs": last["partition-specs"],
        "sort_orders": last.get("sort-orders", []),
        "sort_id": last.get("default-sort-order-id"),
        "current_fields": fields,
        "schema_id": schema_id,
        "spec_id": spec_id,
    }


def reason_history(timeline):

    for index, row in enumerate(timeline):

        if row["reason_id"] is None:
            continue

        if index == 0:

            kind = (
                "PRESENT_AT_V1"
                if row["version"] == 1
                else "ALREADY_IN_EARLIEST_RETAINED"
            )

        elif (
            timeline[index - 1]["version"] + 1
            == row["version"]
        ):

            kind = "ABSENT_THEN_PRESENT"

        else:
            kind = "FIRST_SEEN_AFTER_GAP"

        return {
            "observation": kind,
            "first_seen": row,
            "previous": (
                timeline[index - 1]
                if index
                else None
            ),
        }

    return {"observation": "NOT_SEEN"}


def check_month(info, month, live_ids, file_fields):

    used = set(live_ids) | {info["spec_id"]}

    specs = {
        item["spec-id"]: item["fields"]
        for item in info["specs"]
    }

    source = info["current_fields"].get(month)

    return bool(
        source
        and month in file_fields
        and all(
            any(
                field["name"] == month
                and field["transform"] == "identity"
                and field["source-id"] == source
                for field in specs.get(spec_id, [])
            )
            for spec_id in used
        )
    )


def inspect_layout(s, name, main):

    table = NS + name

    info = history(
        versions(s, name),
        main,
    )

    files = s.table(table + ".files")

    fields = (
        files.schema["partition"].dataType.names
        if "partition" in files.columns
        else []
    )

    group = "spec_id, content"

    if fields:
        group += ", partition"

    stats = s.sql(
        f"""
        SELECT
            {group},
            count(*) AS files,
            sum(file_size_in_bytes) AS bytes,
            min(file_size_in_bytes) AS smallest,
            max(file_size_in_bytes) AS largest
        FROM {table}.files
        GROUP BY {group}
        """
    ).collect()

    info["file_groups"] = [
        row.asDict(recursive=True)
        for row in stats
    ]

    live = sorted({
        row["spec_id"]
        for row in stats
    })

    month = MONTHS[name]

    ok = check_month(
        info,
        month,
        live,
        fields,
    )

    info.update(
        month_field=month,
        month_field_ok=ok,
        live_spec_ids=live,
    )

    active = next(
        item
        for item in info["specs"]
        if item["spec-id"] == info["spec_id"]
    )

    layout = [
        (field["name"], field["transform"])
        for field in active["fields"]
    ]

    print(
        f"{name} "
        f"SCHEMAS={len(info['schemas'])} "
        f"SPECS={len(info['specs'])} "
        f"ACTIVE_SPEC={info['spec_id']} "
        f"LIVE_SPECS={live} "
        f"PARTITIONS={layout} "
        f"DATA_FILES={sum(row['files'] for row in stats if row['content'] == 0)} "
        f"MONTH_FIELD_OK={ok}"
    )

    return info


# ---------------------------------------------------------
# Existing Module 5B and Finance checks
# ---------------------------------------------------------

def baseline_tags():

    doc = json.loads(
        (EVIDENCE / "module_5b_baseline.json").read_bytes()
    )

    require(
        doc["warehouse"] == str(WAREHOUSE)
        and doc["reconciliation_status"] == "PASS"
        and set(doc["snapshots"]) == set(TABLES),
        "Invalid Job 09 baseline",
    )

    return {
        table: str(doc["snapshots"][table])
        for table in TABLES
    }


def check_tags(s, expected):

    for table in TABLES:

        s.catalog.refreshTable(table)

        rows = (
            s.table(table + ".refs")
            .where(f"name = '{TAG}'")
            .collect()
        )

        require(
            len(rows) == 1
            and rows[0]["type"].upper() == "TAG"
            and str(rows[0]["snapshot_id"])
            == expected[table],
            f"Missing or changed 5B tag on {table}",
        )


def finance(s, heads):

    from pyspark.sql import functions as F

    def read(name):

        table = NS + name

        return (
            s.read
            .option("versionAsOf", str(heads[table]))
            .table(table)
        )

    lines = read(ORDERS)
    audit = read(AUDIT)

    if "finance_reason" not in lines.columns:

        return {
            "passed": False,
            "issue": "finance_reason absent",
        }

    flag = F.col("finance_corrected")
    reason = F.trim(F.col("finance_reason"))

    def count_if(expr):
        return F.count(F.when(expr, 1))

    result = lines.agg(

        count_if(flag).alias("corrected"),

        count_if(
            flag & F.col("finance_reason").isNull()
        ).alias("missing_reason"),

        count_if(
            flag & (reason == "")
        ).alias("blank_reason"),

        count_if(
            (~flag) & (reason != "")
        ).alias("unexpected_reason"),

        count_if(
            flag.isNull()
        ).alias("missing_flag"),

    ).first().asDict()

    observed = (
        lines.where(flag)
        .select(
            "order_id",
            "line_no",
            reason,
            "discount_ghs",
            "source_system",
        )
        .limit(1885)
        .collect()
    )

    instructions = (
        audit.select(
            "order_id",
            "line_no",
            F.trim("reason"),
            "correct_discount_ghs",
            "application_status",
        )
        .limit(1892)
        .collect()
    )

    statuses = Counter(
        row[4]
        for row in instructions
    )

    expected = Counter(
        tuple(row[:4])
        for row in instructions
        if row[4] == "applied"
    )

    actual = Counter(
        tuple(row[:4])
        for row in observed
    )

    result.update(

        audit_counts=dict(statuses),

        applied_missing_or_different=sum(
            (expected - actual).values()
        ),

        corrected_missing_or_different=sum(
            (actual - expected).values()
        ),

        corrected_key_count=len({
            tuple(row[:2])
            for row in observed
        }),

        non_platform=sum(
            row[4] != "platform"
            for row in observed
        ),
    )

    result["passed"] = (

        result["corrected"]
        == result["corrected_key_count"]
        == 1884

        and statuses == {
            "applied": 1884,
            "duplicate": 2,
            "unmatched": 5,
        }

        and actual == expected

        and not any(
            result[key]
            for key in (
                "missing_reason",
                "blank_reason",
                "unexpected_reason",
                "missing_flag",
                "non_platform",
            )
        )
    )

    return result


def inspect(s, guard, report):

    require_warehouse(s)

    tags = baseline_tags()

    heads = guard.watch(
        TABLES,
        lambda table: current_snapshot(s, table),
    )

    require(
        all(heads.values()),
        "Missing main snapshot",
    )

    report.update(
        main_snapshots=heads,
        expected_tags=tags,
        layouts={},
    )

    check_tags(s, tags)

    for name in MONTHS:

        report["layouts"][name] = inspect_layout(
            s,
            name,
            heads[NS + name],
        )

    info = report["layouts"][ORDERS]

    observation = reason_history(info["timeline"])

    report["reason_history"] = observation

    print("FINANCE_REASON_HISTORY", observation)

    print(
        "CURRENT_REASON_FIELD_ID",
        info["current_fields"].get("finance_reason"),
    )

    result = finance(s, heads)

    report["finance"] = result

    print("FINANCE", result)

    check_tags(s, tags)

    for name, layout in report["layouts"].items():

        require(
            versions(s, name)[-1][0]
            == layout["timeline"][-1]["version"],
            f"Metadata changed during inspection on {name}",
        )

    guard.finish()

    report["tags_verified"] = len(tags)

    report["month_fields_ok"] = all(
        item["month_field_ok"]
        for item in report["layouts"].values()
    )

    print("TAGS_VERIFIED=9 MAIN_SNAPSHOTS_STABLE=TRUE")

    print(
        "MONTH_FIELDS_OK="
        + str(report["month_fields_ok"])
    )

    report["status"] = (
        "SUCCESS"
        if result["passed"]
        and report["month_fields_ok"]
        else "REVIEW"
    )


# ---------------------------------------------------------
# Experimental table metadata
# ---------------------------------------------------------

def experiment_metadata(s, table):

    require(
        table.startswith(EXPERIMENT_NS + "."),
        "Experimental metadata scope violation",
    )

    s.catalog.refreshTable(table)

    rows = (
        s.table(table + ".metadata_log_entries")
        .select("file")
        .collect()
    )

    require(
        bool(rows),
        "Experimental metadata unavailable",
    )

    name = table.split(".")[-1]

    expected_directory = (
        WAREHOUSE
        / "evolution_trial"
        / name
        / "metadata"
    ).resolve()

    candidates = []

    for row in rows:

        parsed = urlsplit(row["file"])

        path = Path(
            unquote(parsed.path)
        ).resolve()

        match = re.fullmatch(
            r"v([0-9]+)(?:[.]gz)?[.]metadata[.]json(?:[.]gz)?",
            path.name,
        )

        require(
            parsed.scheme in ("", "file")
            and not parsed.netloc
            and match
            and path.parent == expected_directory,
            f"Unexpected experimental metadata: {path}",
        )

        candidates.append(
            (int(match[1]), path)
        )

    version, path = max(
        candidates,
        key=lambda item: item[0],
    )

    opener = (
        gzip.open
        if ".gz" in path.suffixes
        else open
    )

    with opener(path, "rt", encoding="utf-8") as stream:
        doc = json.load(stream)

    spec_id = doc["default-spec-id"]

    spec = next(
        item
        for item in doc["partition-specs"]
        if item["spec-id"] == spec_id
    )

    return {
        "version": version,
        "uuid": doc["table-uuid"],
        "schema_id": doc["current-schema-id"],
        "spec_id": spec_id,
        "snapshot": str(
            doc.get("current-snapshot-id")
        ),
        "partition_fields": [
            field["name"]
            for field in spec["fields"]
        ],
    }


def experiment_head(s, table):

    if not s.catalog.tableExists(table):
        return None

    info = experiment_metadata(s, table)

    # A string remains compatible with the existing
    # publication guard's JSON recovery records.
    return (
        f"{info['uuid']}:"
        f"{info['version']}:"
        f"{info['snapshot']}"
    )


def live_heads(s):

    result = {}

    for table in TABLES:

        s.catalog.refreshTable(table)

        rows = (
            s.table(table + ".metadata_log_entries")
            .select("file")
            .collect()
        )

        require(
            bool(rows),
            f"Missing metadata for {table}",
        )

        name = table.split(".")[-1]

        latest = max(
            metadata_path(name, row["file"])[0]
            for row in rows
        )

        result[table] = (
            f"{latest}:"
            f"{current_snapshot(s, table)}"
        )

    return result


# ---------------------------------------------------------
# Experimental validation and measurements
# ---------------------------------------------------------

def data_files(s, table):

    return (
        s.table(table + ".files")
        .where("content = 0")
    )


def file_paths(s, table):

    return {
        row["file_path"]
        for row in (
            data_files(s, table)
            .select("file_path")
            .collect()
        )
    }


def outside_month_files(s, table, month):

    from pyspark.sql import functions as F

    return {
        row["file_path"]
        for row in (
            data_files(s, table)
            .where(
                F.col("partition.event_month") != month
            )
            .select("file_path")
            .collect()
        )
    }


def file_summary(s, table):

    from pyspark.sql import functions as F

    files = data_files(s, table)

    summary = files.agg(

        F.count("*").alias("files"),

        F.sum("record_count").alias("records"),

        F.sum("file_size_in_bytes").alias("bytes"),

        F.min("file_size_in_bytes").alias("min_bytes"),

        F.avg("file_size_in_bytes").alias("avg_bytes"),

        F.expr(
            "percentile_approx(file_size_in_bytes, 0.5)"
        ).alias("median_bytes"),

        F.max("file_size_in_bytes").alias("max_bytes"),

    ).first().asDict()

    summary["specifications"] = [

        row.asDict()

        for row in (
            files.groupBy("spec_id")
            .agg(
                F.count("*").alias("files"),
                F.sum("record_count").alias("records"),
            )
            .orderBy("spec_id")
            .collect()
        )
    ]

    return summary


def category_counts(frame):

    return {

        (row["event_month"], row["category"]): row["count"]

        for row in (
            frame.groupBy("event_month", "category")
            .count()
            .collect()
        )
    }


def assert_same_rows(actual, expected, description):

    actual = actual.select(*expected.columns)

    require(
        actual.exceptAll(expected).limit(1).count() == 0,
        f"{description}: unexpected or changed records",
    )

    require(
        expected.exceptAll(actual).limit(1).count() == 0,
        f"{description}: missing records",
    )

    print(f"ROW_COMPARISON={description} PASS")


def benchmark(s, table, label):

    from pyspark.sql import functions as F

    queries = {

        "90d_all": """
            event_date >= DATE '2026-07-03'
            AND event_date < DATE '2026-10-01'
        """,

        "90d_phones": """
            event_date >= DATE '2026-07-03'
            AND event_date < DATE '2026-10-01'
            AND category = 'Phones and Accessories'
        """,

        "1d_phones": """
            event_date = DATE '2026-09-30'
            AND category = 'Phones and Accessories'
        """,
    }

    results = {}
    answers = {}

    for name, predicate in queries.items():

        timings = []
        expected = None

        for index in range(
            WARMUP_RUNS + MEASURED_RUNS
        ):

            group = f"{label}_{name}_{index}"

            s.sparkContext.setJobGroup(
                group,
                group,
            )

            try:

                start = perf_counter()

                rows = (

                    s.table(table)

                    .where(predicate)

                    .groupBy(
                        "event_date",
                        "category",
                    )

                    .agg(

                        F.count_if(
                            F.col("event_type") == "page_view"
                        ).alias("views"),

                        F.count_if(
                            F.col("event_type") == "cart_add"
                        ).alias("cart_adds"),

                        F.count_if(
                            F.col("event_type") == "purchase"
                        ).alias("purchases"),
                    )

                    .orderBy(
                        "event_date",
                        "category",
                    )

                    .collect()
                )

                elapsed = perf_counter() - start

            finally:

                s.sparkContext.setLocalProperty(
                    "spark.jobGroup.id",
                    None,
                )

                s.sparkContext.setLocalProperty(
                    "spark.job.description",
                    None,
                )

            answer = [
                tuple(row)
                for row in rows
            ]

            if expected is None:
                expected = answer

            require(
                answer == expected,
                f"Unstable query results: {name}",
            )

            if index >= WARMUP_RUNS:
                timings.append(elapsed)

        answers[name] = expected

        results[name] = {
            "runs": MEASURED_RUNS,
            "warmup_runs": WARMUP_RUNS,
            "seconds": timings,
            "median_seconds": median(timings),
            "worst_seconds": max(timings),
            "result_rows": len(expected),
        }

        print(
            f"LAYOUT={label} "
            f"QUERY={name} "
            f"MEDIAN_SECONDS={median(timings):.3f} "
            f"WORST_SECONDS={max(timings):.3f}"
        )

    return results, answers


def capture_state(s, table, label, report):

    metadata = experiment_metadata(s, table)
    files = file_summary(s, table)

    report["states"][label] = {
        "metadata": metadata,
        "files": files,
    }

    print(
        f"STATE={label} "
        f"SCHEMA_ID={metadata['schema_id']} "
        f"SPEC_ID={metadata['spec_id']} "
        f"PARTITIONS={metadata['partition_fields']} "
        f"FILES={files['files']} "
        f"RECORDS={files['records']} "
        f"SIZE_MIB={files['bytes'] / 1048576:.3f}"
    )

    return metadata


def overwrite_experiment(
    s,
    guard,
    table,
    frame,
    predicate,
):

    require(
        table.startswith(EXPERIMENT_NS + "."),
        "Experimental write scope violation",
    )

    start = perf_counter()

    with guard.writing(table):

        (
            frame.writeTo(table)

            .option(
                "snapshot-property.kk_run_id",
                guard.run_id,
            )

            .overwrite(predicate)
        )

    s.catalog.refreshTable(table)

    return perf_counter() - start


# ---------------------------------------------------------
# Controlled evolution experiment
# ---------------------------------------------------------

def experiment(s, guard, report):

    from pyspark.sql import functions as F

    require_warehouse(s)

    target = (
        EXPERIMENT_NS
        + ".clickstream_"
        + uuid4().hex[:12]
    )

    require(
        not s.catalog.tableExists(target),
        "Experimental table already exists",
    )

    guard.watch(
        [target],
        lambda table: experiment_head(s, table),
    )

    report["experimental_table"] = target
    report["states"] = {}
    report["checks"] = {}
    report["benchmarks"] = {}
    report["write_seconds"] = {}

    report["spark_application_id"] = (
        s.sparkContext.applicationId
    )

    report["spark_version"] = s.version

    report["spark_settings"] = {

        "shuffle_partitions": s.conf.get(
            "spark.sql.shuffle.partitions"
        ),

        "aqe_enabled": s.conf.get(
            "spark.sql.adaptive.enabled"
        ),

        "max_partition_bytes": s.conf.get(
            "spark.sql.files.maxPartitionBytes"
        ),
    }

    source_snapshot = current_snapshot(
        s,
        EXPERIMENT_SOURCE,
    )

    require(
        source_snapshot is not None,
        "Source snapshot unavailable",
    )

    report["source_snapshot"] = str(source_snapshot)

    original = (

        s.read

        .option(
            "versionAsOf",
            str(source_snapshot),
        )

        .table(EXPERIMENT_SOURCE)

        .where(
            F.col("event_month").isin(
                *EXPERIMENT_MONTHS
            )
        )
    )

    require(
        "app_version" in original.columns,
        "Expected source column app_version is absent",
    )

    expected_counts = category_counts(original)

    require(
        {month for month, _ in expected_counts}
        == set(EXPERIMENT_MONTHS),
        "Unexpected experimental month coverage",
    )

    expected_total = sum(expected_counts.values())

    report["expected_records"] = expected_total

    print(
        f"EXPERIMENT_TABLE={target} "
        f"EXPECTED_RECORDS={expected_total}"
    )

    s.sql(
        f"CREATE NAMESPACE IF NOT EXISTS {EXPERIMENT_NS}"
    )

    # -----------------------------------------------------
    # A. Establish the monthly-partitioned baseline.
    # -----------------------------------------------------

    baseline_frame = original.drop("app_version")

    start = perf_counter()

    with guard.writing(target):

        (

            baseline_frame.writeTo(target)

            .using("iceberg")

            .partitionedBy("event_month")

            .tableProperty(
                "format-version",
                "2",
            )

            .tableProperty(
                "write.parquet.compression-codec",
                COMPRESSION,
            )

            .option(
                "snapshot-property.kk_run_id",
                guard.run_id,
            )

            .create()
        )

    report["write_seconds"]["baseline_create"] = (
        perf_counter() - start
    )

    initial = capture_state(
        s,
        target,
        "A_monthly",
        report,
    )

    require(
        initial["partition_fields"] == ["event_month"],
        "Unexpected initial partition specification",
    )

    require(
        category_counts(s.table(target)) == expected_counts,
        "Baseline category counts differ from source",
    )

    initial_files = file_paths(s, target)

    initial_snapshot = initial["snapshot"]

    require(
        initial_snapshot not in ("None", "-1"),
        "Initial snapshot unavailable",
    )

    baseline_metrics, baseline_answers = benchmark(
        s,
        target,
        "A_monthly",
    )

    report["benchmarks"]["A_monthly"] = baseline_metrics

    # -----------------------------------------------------
    # B. Evolve the schema without rewriting existing files.
    # -----------------------------------------------------

    with guard.writing(target):

        s.sql(
            f"""
            ALTER TABLE {target}
            ADD COLUMNS (app_version STRING)
            """
        )

    evolved_schema = capture_state(
        s,
        target,
        "schema_evolved",
        report,
    )

    require(
        evolved_schema["uuid"] == initial["uuid"],
        "Schema evolution changed table identity",
    )

    require(
        evolved_schema["schema_id"] != initial["schema_id"],
        "Schema ID did not change",
    )

    require(
        evolved_schema["spec_id"] == initial["spec_id"],
        "Schema evolution unexpectedly changed partitioning",
    )

    require(
        evolved_schema["snapshot"] == initial_snapshot,
        "Schema evolution changed the data snapshot",
    )

    require(
        file_paths(s, target) == initial_files,
        "Schema evolution rewrote existing data files",
    )

    require(
        s.table(target)
        .where(F.col("app_version").isNotNull())
        .limit(1)
        .count() == 0,
        "Existing records did not receive NULL app_version",
    )

    report["checks"]["schema_evolution"] = True

    print("SCHEMA_EVOLUTION=PASS")

    # -----------------------------------------------------
    # C. Evolve partitioning without rewriting history.
    # -----------------------------------------------------

    with guard.writing(target):

        s.sql(
            f"""
            ALTER TABLE {target}
            ADD PARTITION FIELD category
            """
        )

    evolved_partition = capture_state(
        s,
        target,
        "B_metadata_only",
        report,
    )

    require(
        evolved_partition["uuid"] == initial["uuid"],
        "Partition evolution changed table identity",
    )

    require(
        evolved_partition["spec_id"] != initial["spec_id"],
        "Partition specification ID did not change",
    )

    require(
        evolved_partition["partition_fields"]
        == ["event_month", "category"],
        "Unexpected evolved partition specification",
    )

    require(
        evolved_partition["snapshot"] == initial_snapshot,
        "Partition evolution changed the data snapshot",
    )

    require(
        file_paths(s, target) == initial_files,
        "Partition evolution rewrote existing data files",
    )

    metadata_metrics, metadata_answers = benchmark(
        s,
        target,
        "B_metadata_only",
    )

    require(
        metadata_answers == baseline_answers,
        "Metadata evolution changed analytical results",
    )

    report["benchmarks"]["B_metadata_only"] = (
        metadata_metrics
    )

    report["checks"]["partition_evolution"] = True

    print("PARTITION_EVOLUTION=PASS")

    # -----------------------------------------------------
    # D. Replace August using the evolved specification.
    # -----------------------------------------------------

    unaffected_before = outside_month_files(
        s,
        target,
        REPLACEMENT_MONTH,
    )

    replacement = (

        original

        .where(
            F.col("event_month") == REPLACEMENT_MONTH
        )

        .select(*s.table(target).columns)
    )

    report["write_seconds"]["august_replacement"] = (
        overwrite_experiment(
            s,
            guard,
            target,
            replacement,
            F.col("event_month") == REPLACEMENT_MONTH,
        )
    )

    mixed = capture_state(
        s,
        target,
        "mixed_specifications",
        report,
    )

    live_specs = {

        row["spec_id"]

        for row in (
            data_files(s, target)
            .select("spec_id")
            .distinct()
            .collect()
        )
    }

    require(
        live_specs == {
            initial["spec_id"],
            evolved_partition["spec_id"],
        },
        "Expected old and new specifications to coexist",
    )

    require(
        outside_month_files(
            s,
            target,
            REPLACEMENT_MONTH,
        ) == unaffected_before,
        "Monthly replacement modified unrelated files",
    )

    require(
        category_counts(s.table(target)) == expected_counts,
        "Monthly replacement changed category counts",
    )

    assert_same_rows(

        s.table(target).where(
            F.col("event_month") == REPLACEMENT_MONTH
        ),

        replacement,

        "August replacement",
    )

    report["checks"]["mixed_specifications"] = True
    report["checks"]["monthly_isolation"] = True

    print("MIXED_SPECIFICATIONS=PASS")
    print("MONTHLY_ISOLATION=PASS")

    # -----------------------------------------------------
    # E. Test an absent category and an empty replacement.
    # -----------------------------------------------------

    without_appliances = replacement.where(

        F.col("category").isNull()

        | (F.col("category") != "Appliances")
    )

    overwrite_experiment(
        s,
        guard,
        target,
        without_appliances,
        F.col("event_month") == REPLACEMENT_MONTH,
    )

    require(
        s.table(target)
        .where(
            (F.col("event_month") == REPLACEMENT_MONTH)
            & (F.col("category") == "Appliances")
        )
        .limit(1)
        .count() == 0,
        "Stale category records survived overwrite",
    )

    require(
        category_counts(
            s.table(target).where(
                F.col("event_month") == REPLACEMENT_MONTH
            )
        ) == category_counts(without_appliances),
        "Absent-category replacement counts differ",
    )

    report["checks"]["absent_category_removed"] = True

    overwrite_experiment(
        s,
        guard,
        target,
        replacement.limit(0),
        F.col("event_month") == REPLACEMENT_MONTH,
    )

    require(
        s.table(target)
        .where(
            F.col("event_month") == REPLACEMENT_MONTH
        )
        .limit(1)
        .count() == 0,
        "Empty replacement left stale records",
    )

    require(
        outside_month_files(
            s,
            target,
            REPLACEMENT_MONTH,
        ) == unaffected_before,
        "Empty replacement modified unrelated months",
    )

    report["checks"]["empty_month_replacement"] = True

    print("ABSENT_CATEGORY_REMOVED=PASS")
    print("EMPTY_MONTH_REPLACEMENT=PASS")

    # Restore the complete August data.

    overwrite_experiment(
        s,
        guard,
        target,
        replacement,
        F.col("event_month") == REPLACEMENT_MONTH,
    )

    require(
        category_counts(s.table(target)) == expected_counts,
        "August restoration failed",
    )

    # -----------------------------------------------------
    # F. Rewrite the experimental three-month history.
    # -----------------------------------------------------

    report["write_seconds"]["physical_rewrite"] = (
        overwrite_experiment(

            s,

            guard,

            target,

            original.select(
                *s.table(target).columns
            ),

            F.lit(True),
        )
    )

    final = capture_state(
        s,
        target,
        "C_physical_evolution",
        report,
    )

    require(
        final["uuid"] == initial["uuid"],
        "Full overwrite recreated the table",
    )

    require(
        final["spec_id"] == evolved_partition["spec_id"],
        "Full overwrite reset the partition specification",
    )

    final_specs = {

        row["spec_id"]

        for row in (
            data_files(s, target)
            .select("spec_id")
            .distinct()
            .collect()
        )
    }

    require(
        final_specs == {evolved_partition["spec_id"]},
        "Final files do not use the evolved specification",
    )

    require(
        category_counts(s.table(target)) == expected_counts,
        "Final category counts differ from source",
    )

    assert_same_rows(
        s.table(target),
        original,
        "Final evolved table",
    )

    report["checks"]["full_overwrite"] = True
    report["checks"]["record_preservation"] = True
    report["checks"]["null_categories_preserved"] = True

    physical_metrics, physical_answers = benchmark(
        s,
        target,
        "C_physical_evolution",
    )

    require(
        physical_answers == baseline_answers,
        "Physical evolution changed analytical results",
    )

    report["benchmarks"]["C_physical_evolution"] = (
        physical_metrics
    )

    report["checks"]["analytical_correctness"] = True

    # -----------------------------------------------------
    # G. Confirm the original snapshot remains accessible.
    # -----------------------------------------------------

    historical = (

        s.read

        .option(
            "versionAsOf",
            initial_snapshot,
        )

        .table(target)

        .select(*baseline_frame.columns)
    )

    assert_same_rows(
        historical,
        baseline_frame,
        "Original historical snapshot",
    )

    report["checks"]["historical_snapshot"] = True

    print("HISTORICAL_SNAPSHOT=PASS")

    # -----------------------------------------------------
    # H. Compare measured performance.
    # -----------------------------------------------------

    report["comparison"] = {}

    for name in baseline_metrics:

        before = baseline_metrics[name]["median_seconds"]

        metadata_only = (
            metadata_metrics[name]["median_seconds"]
        )

        after = (
            physical_metrics[name]["median_seconds"]
        )

        improvement = (
            (before - after) / before * 100
            if before > 0
            else None
        )

        report["comparison"][name] = {

            "monthly_seconds": before,

            "metadata_only_seconds": metadata_only,

            "physical_evolution_seconds": after,

            "improvement_percent": improvement,
        }

        print(
            f"QUERY={name} "
            f"BEFORE={before:.3f}s "
            f"METADATA_ONLY={metadata_only:.3f}s "
            f"AFTER={after:.3f}s "
            f"IMPROVEMENT={improvement:.2f}%"
        )

    report["checks"]["all_experimental_checks"] = all(
        report["checks"].values()
    )

    # The caller verifies the live tables and protected
    # tags before marking this publication complete.


# ---------------------------------------------------------
# Entry point
# ---------------------------------------------------------

def main():

    parser = argparse.ArgumentParser(
        description=__doc__,
        allow_abbrev=False,
    )

    mode = parser.add_mutually_exclusive_group(
        required=True
    )

    mode.add_argument(
        "--inspect",
        action="store_true",
    )

    mode.add_argument(
        "--experiment",
        action="store_true",
    )

    args = parser.parse_args()

    label = (
        "evolution_experiment"
        if args.experiment
        else "evolution_inspect"
    )

    run = label + "_" + uuid4().hex

    report = {

        "run_id": run,

        "mode": (
            "experiment"
            if args.experiment
            else "inspect"
        ),

        "status": "FAIL",

        "started_utc": datetime.now(
            timezone.utc
        ).isoformat(),
    }

    EVIDENCE.mkdir(exist_ok=True)

    output = EVIDENCE / (run + ".json")

    try:

        require(
            os.getenv("KK_TRIAL") != "1",
            "This job requires the configured live catalog",
        )

        if args.inspect:

            with pipeline_access(
                run,
                read_only=True,
            ) as guard:

                s = build_spark_session(
                    "05A-Evolution-Inspection"
                )

                try:

                    inspect(s, guard, report)

                finally:

                    stop_spark_session(s)

        else:

            # Prevent participating live writers from
            # modifying the source during the experiment.

            with pipeline_access(
                run + "_source",
                read_only=True,
            ) as live_guard:

                # Experimental failures use a separate
                # recovery record from the live pipeline.

                with pipeline_access(
                    run,
                    read_only=False,
                    folder=EXPERIMENT_CONTROL,
                ) as guard:

                    s = build_spark_session(
                        "05A-Evolution-Experiment"
                    )

                    try:

                        require_warehouse(s)

                        tags = baseline_tags()

                        before = live_guard.watch(
                            TABLES,
                            lambda table: current_snapshot(
                                s,
                                table,
                            ),
                        )

                        metadata_before = live_heads(s)

                        check_tags(s, tags)

                        experiment(
                            s,
                            guard,
                            report,
                        )

                        check_tags(s, tags)

                        require(
                            live_heads(s) == metadata_before,
                            "Live table metadata changed",
                        )

                        require(
                            all(
                                current_snapshot(s, table)
                                == snapshot
                                for table, snapshot
                                in before.items()
                            ),
                            "Live table snapshot changed",
                        )

                        report["checks"][
                            "live_metadata_unchanged"
                        ] = True

                        report["checks"][
                            "live_snapshots_unchanged"
                        ] = True

                        report["checks"][
                            "protected_tags_unchanged"
                        ] = True

                        report["tags_verified"] = len(tags)

                        live_guard.finish()
                        guard.finish()

                        report["status"] = "SUCCESS"

                        print(
                            "TAGS_VERIFIED=9 "
                            "LIVE_SNAPSHOTS_STABLE=TRUE "
                            "LIVE_METADATA_STABLE=TRUE"
                        )

                    finally:

                        stop_spark_session(s)

    except BaseException as exc:

        report.update(
            status="FAIL",
            error=str(exc),
        )

        raise

    finally:

        report["finished_utc"] = datetime.now(
            timezone.utc
        ).isoformat()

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

        print("EVIDENCE=" + str(output))
        print("STATUS=" + report["status"])

    return (
        0
        if report["status"] == "SUCCESS"
        else 2
    )


if __name__ == "__main__":
    sys.exit(main())