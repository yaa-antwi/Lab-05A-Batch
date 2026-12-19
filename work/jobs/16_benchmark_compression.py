#!/usr/bin/env python3
"""Compare Snappy and ZSTD on identical Iceberg datasets."""

import json
import os
import re
import sys

from datetime import datetime, timezone
from pathlib import Path
from statistics import median
from time import perf_counter
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from common.spark_results import bounded_rows, compare_rows

from common.spark_session import (
    build_spark_session,
    stop_spark_session,
)

from common.iceberg_checks import (
    require_warehouse,
    current_snapshot,
)

from common.write_guard import pipeline_access

from pyspark.sql import functions as F


EVIDENCE = ROOT / "evidence"

WAREHOUSE = Path("/home/jovyan/lake/warehouse")

CONTROL = Path(
    "/home/jovyan/lake/05a-control/compression"
)

NAMESPACE = "lake.compression_trial"

SOURCE = "lake.curated.fact_clickstream_event"

TAG = "module_5b_baseline"

MONTHS = (
    "2026-07",
    "2026-08",
    "2026-09",
)

CODECS = ("snappy", "zstd")

WARMUP_RUNS = 1
MEASURED_RUNS = 3

TARGET_FILE_BYTES = 128 * 1024 * 1024

QUERIES = {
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


# ---------------------------------------------------------
# General validation
# ---------------------------------------------------------

def require(condition, message):
    if not condition:
        raise ValueError(message)


def parse_bytes(value):
    """Normalise Spark byte-size configuration values."""

    raw = str(value).strip().lower()

    match = re.fullmatch(
        r"(\d+)\s*([a-z]*)",
        raw,
    )

    require(
        match is not None,
        f"Invalid byte-size configuration: {value}",
    )

    number = int(match.group(1))
    unit = match.group(2)

    multipliers = {
        "": 1,
        "b": 1,

        "k": 1024,
        "kb": 1024,
        "kib": 1024,

        "m": 1024 ** 2,
        "mb": 1024 ** 2,
        "mib": 1024 ** 2,

        "g": 1024 ** 3,
        "gb": 1024 ** 3,
        "gib": 1024 ** 3,

        "t": 1024 ** 4,
        "tb": 1024 ** 4,
        "tib": 1024 ** 4,
    }

    require(
        unit in multipliers,
        f"Unsupported byte-size unit: {unit}",
    )

    return number * multipliers[unit]


def validate_spark_settings(spark):

    raw_partition_bytes = spark.conf.get(
        "spark.sql.files.maxPartitionBytes"
    )

    settings = {
        "shuffle_partitions": int(
            spark.conf.get(
                "spark.sql.shuffle.partitions"
            )
        ),

        "aqe_enabled": str(
            spark.conf.get(
                "spark.sql.adaptive.enabled"
            )
        ).strip().lower() == "true",

        "max_partition_bytes_raw":
            raw_partition_bytes,

        "max_partition_bytes":
            parse_bytes(raw_partition_bytes),

        "target_file_bytes":
            TARGET_FILE_BYTES,

        "distribution_mode":
            "hash",
    }

    print(
        "SPARK_SETTINGS="
        + json.dumps(settings, sort_keys=True)
    )

    require(
        settings["shuffle_partitions"] == 200,
        (
            "Unexpected shuffle partitions: "
            f"{settings['shuffle_partitions']}"
        ),
    )

    require(
        settings["aqe_enabled"],
        "Adaptive Query Execution must be enabled",
    )

    require(
        settings["max_partition_bytes"]
        == 128 * 1024 * 1024,
        (
            "Unexpected maximum input partition size: "
            f"{settings['max_partition_bytes']} bytes"
        ),
    )

    return settings


# ---------------------------------------------------------
# Live table protection
# ---------------------------------------------------------

def load_baseline():

    document = json.loads(
        (EVIDENCE / "module_5b_baseline.json")
        .read_bytes()
    )

    require(
        document["warehouse"] == str(WAREHOUSE),
        "Unexpected baseline warehouse",
    )

    require(
        document["reconciliation_status"] == "PASS",
        "Baseline reconciliation has not passed",
    )

    snapshots = document["snapshots"]

    require(
        len(snapshots) == 9
        and SOURCE in snapshots,
        "Unexpected baseline table coverage",
    )

    require(
        all(
            table.startswith("lake.curated.")
            for table in snapshots
        ),
        "Unexpected baseline table namespace",
    )

    return {
        table: str(snapshot)
        for table, snapshot in snapshots.items()
    }


def check_tags(spark, expected):

    for table, snapshot in expected.items():

        spark.catalog.refreshTable(table)

        rows = (
            spark.table(table + ".refs")
            .where(F.col("name") == TAG).take(2)
        )

        require(
            len(rows) == 1
            and rows[0]["type"].upper() == "TAG"
            and str(rows[0]["snapshot_id"]) == snapshot,
            f"Protected tag changed: {table}",
        )


def table_head(spark, table):

    if not spark.catalog.tableExists(table):
        return None

    spark.catalog.refreshTable(table)

    metadata = (
        spark.table(table + ".metadata_log_entries")
        .orderBy(
            F.col("timestamp").desc(),
            F.col("file").desc(),
        )
        .select("file")
        .first()
    )

    require(
        metadata is not None,
        f"Missing metadata: {table}",
    )

    snapshot = current_snapshot(spark, table)

    return json.dumps(
        {
            "metadata": metadata["file"],
            "snapshot": str(snapshot),
        },
        sort_keys=True,
    )


# ---------------------------------------------------------
# Data validation
# ---------------------------------------------------------

def category_counts(frame):

    rows = (
        bounded_rows(
            frame.groupBy(
                "event_month",
                "category",
            )
            .count(),
            128,
        )
    )

    return {
        (
            row["event_month"],
            row["category"],
        ): row["count"]
        for row in rows
    }


def assert_same_rows(actual, expected, label):

    differences = compare_rows(expected, actual.select(*expected.columns))
    require(
        differences["additional"] == 0,
        f"{label}: unexpected or changed records",
    )
    require(
        differences["missing"] == 0,
        f"{label}: missing records",
    )

    print(f"RECORD_COMPARISON={label} PASS")


# ---------------------------------------------------------
# Physical file measurements
# ---------------------------------------------------------

def file_stats(spark, table):

    files = (
        spark.table(table + ".files")
        .where(F.col("content") == 0)
    )

    result = files.agg(

        F.count("*").alias("files"),

        F.sum("record_count").alias("records"),

        F.sum(
            "file_size_in_bytes"
        ).alias("bytes"),

        F.min(
            "file_size_in_bytes"
        ).alias("min_bytes"),

        F.avg(
            "file_size_in_bytes"
        ).alias("avg_bytes"),

        F.expr(
            "percentile_approx(file_size_in_bytes, 0.5)"
        ).alias("median_bytes"),

        F.max(
            "file_size_in_bytes"
        ).alias("max_bytes"),

        F.count_if(
            F.col("file_size_in_bytes")
            < 32 * 1024 * 1024
        ).alias("files_under_32_mib"),

    ).first().asDict()

    require(
        result["files"] > 0
        and result["bytes"] > 0,
        f"No data files: {table}",
    )

    result["size_mib"] = (
        result["bytes"] / 1048576
    )

    result["avg_mib"] = (
        result["avg_bytes"] / 1048576
    )

    return result


def table_properties(spark, table):

    return {
        row["key"]: row["value"]
        for row in bounded_rows(spark.sql(
            f"SHOW TBLPROPERTIES {table}"
        ), 256)
    }


# ---------------------------------------------------------
# Experimental table creation
# ---------------------------------------------------------

def create_table(
    spark,
    guard,
    source,
    table,
    codec,
):

    require(
        codec in CODECS,
        f"Unsupported experimental codec: {codec}",
    )

    require(
        table.startswith(NAMESPACE + "."),
        "Experimental write scope violation",
    )

    require(
        not spark.catalog.tableExists(table),
        f"Experimental table already exists: {table}",
    )

    group = f"compression_write_{codec}"

    spark.sparkContext.setJobGroup(
        group,
        group,
    )

    try:

        start = perf_counter()

        with guard.writing(table):

            (
                source.writeTo(table)

                .using("iceberg")

                .partitionedBy("event_month")

                .tableProperty(
                    "format-version",
                    "2",
                )

                .tableProperty(
                    "write.format.default",
                    "parquet",
                )

                .tableProperty(
                    "write.parquet.compression-codec",
                    codec,
                )

                .tableProperty(
                    "write.target-file-size-bytes",
                    str(TARGET_FILE_BYTES),
                )

                .tableProperty(
                    "write.distribution-mode",
                    "hash",
                )

                .option(
                    "snapshot-property.kk_run_id",
                    guard.run_id,
                )

                .create()
            )

        elapsed = perf_counter() - start

    finally:

        spark.sparkContext.setLocalProperty(
            "spark.jobGroup.id",
            None,
        )

        spark.sparkContext.setLocalProperty(
            "spark.job.description",
            None,
        )

    spark.catalog.refreshTable(table)

    properties = table_properties(
        spark,
        table,
    )

    require(
        properties.get(
            "write.parquet.compression-codec"
        ) == codec,
        f"Unexpected configured codec: {table}",
    )

    require(
        properties.get(
            "write.format.default"
        ) == "parquet",
        f"Unexpected file format: {table}",
    )

    require(
        parse_bytes(
            properties.get(
                "write.target-file-size-bytes",
                "0",
            )
        ) == TARGET_FILE_BYTES,
        f"Unexpected target file size: {table}",
    )

    stats = file_stats(
        spark,
        table,
    )

    print(
        f"CODEC={codec} "
        f"WRITE_SECONDS={elapsed:.3f} "
        f"FILES={stats['files']} "
        f"RECORDS={stats['records']} "
        f"SIZE_MIB={stats['size_mib']:.3f} "
        f"AVG_FILE_MIB={stats['avg_mib']:.3f}"
    )

    return {
        "table": table,
        "codec": codec,
        "write_seconds": elapsed,
        "properties": properties,
        "files": stats,
    }


# ---------------------------------------------------------
# Analytical query benchmark
# ---------------------------------------------------------

def execute_query(
    spark,
    table,
    predicate,
    group,
):

    spark.sparkContext.setJobGroup(
        group,
        group,
    )

    try:

        start = perf_counter()

        rows = (

            bounded_rows(
                spark.table(table)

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
                ),
                2048,
            )
        )

        elapsed = perf_counter() - start

    finally:

        spark.sparkContext.setLocalProperty(
            "spark.jobGroup.id",
            None,
        )

        spark.sparkContext.setLocalProperty(
            "spark.job.description",
            None,
        )

    return elapsed, [
        tuple(row)
        for row in rows
    ]


def benchmark(spark, tables):

    results = {
        codec: {}
        for codec in CODECS
    }

    for query, predicate in QUERIES.items():

        timings = {
            codec: []
            for codec in CODECS
        }

        expected = None

        for index in range(
            WARMUP_RUNS + MEASURED_RUNS
        ):

            # Alternate execution order to reduce
            # systematic cache and scheduling bias.

            order = (
                CODECS
                if index % 2 == 0
                else tuple(reversed(CODECS))
            )

            for codec in order:

                group = (
                    f"compression_{codec}_"
                    f"{query}_{index}"
                )

                elapsed, answer = execute_query(
                    spark,
                    tables[codec],
                    predicate,
                    group,
                )

                if expected is None:
                    expected = answer

                require(
                    answer == expected,
                    (
                        "Query results differ: "
                        f"{codec}/{query}"
                    ),
                )

                if index >= WARMUP_RUNS:
                    timings[codec].append(elapsed)

                print(
                    f"CODEC={codec} "
                    f"QUERY={query} "
                    f"RUN={index} "
                    f"WARMUP={index < WARMUP_RUNS} "
                    f"SECONDS={elapsed:.3f}"
                )

        for codec in CODECS:

            values = timings[codec]

            require(
                len(values) == MEASURED_RUNS,
                f"Incomplete benchmark: {codec}/{query}",
            )

            results[codec][query] = {

                "runs": len(values),

                "warmup_runs": WARMUP_RUNS,

                "seconds": values,

                "median_seconds": median(values),

                "worst_seconds": max(values),

                "result_rows": len(expected),
            }

            print(
                f"CODEC={codec} "
                f"QUERY={query} "
                f"MEDIAN_SECONDS={median(values):.3f} "
                f"WORST_SECONDS={max(values):.3f}"
            )

    return results


# ---------------------------------------------------------
# Comparison
# ---------------------------------------------------------

def compare(report):

    snappy = report["codecs"]["snappy"]
    zstd = report["codecs"]["zstd"]

    snappy_bytes = snappy["files"]["bytes"]
    zstd_bytes = zstd["files"]["bytes"]

    storage_reduction = (
        (snappy_bytes - zstd_bytes)
        / snappy_bytes
        * 100
    )

    write_change = (
        (
            zstd["write_seconds"]
            - snappy["write_seconds"]
        )
        / snappy["write_seconds"]
        * 100
    )

    result = {

        "zstd_storage_reduction_percent":
            storage_reduction,

        "zstd_write_runtime_change_percent":
            write_change,

        "queries": {},
    }

    print(
        "ZSTD_STORAGE_REDUCTION_PERCENT="
        f"{storage_reduction:.2f}"
    )

    print(
        "ZSTD_WRITE_RUNTIME_CHANGE_PERCENT="
        f"{write_change:.2f}"
    )

    for query in QUERIES:

        before = (
            report["benchmarks"]["snappy"]
            [query]["median_seconds"]
        )

        after = (
            report["benchmarks"]["zstd"]
            [query]["median_seconds"]
        )

        change = (
            (after - before)
            / before
            * 100
        )

        result["queries"][query] = {

            "snappy_seconds": before,

            "zstd_seconds": after,

            "zstd_runtime_change_percent": change,
        }

        print(
            f"QUERY={query} "
            f"SNAPPY={before:.3f}s "
            f"ZSTD={after:.3f}s "
            f"ZSTD_CHANGE_PERCENT={change:.2f}"
        )

    return result


# ---------------------------------------------------------
# Controlled experiment
# ---------------------------------------------------------

def experiment(
    spark,
    guard,
    report,
):

    require_warehouse(spark)

    suffix = uuid4().hex[:12]

    tables = {
        codec: (
            f"{NAMESPACE}."
            f"clickstream_{codec}_{suffix}"
        )
        for codec in CODECS
    }

    report["tables"] = tables

    report["spark_application_id"] = (
        spark.sparkContext.applicationId
    )

    report["spark_version"] = spark.version

    # Normalise the configuration before comparison.
    # Spark may return 134217728b instead of 134217728.

    report["settings"] = validate_spark_settings(
        spark
    )

    spark.sql(
        f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}"
    )

    guard.watch(
        list(tables.values()),
        lambda table: table_head(
            spark,
            table,
        ),
    )

    snapshot = current_snapshot(
        spark,
        SOURCE,
    )

    require(
        snapshot is not None,
        "Source snapshot unavailable",
    )

    report["source_snapshot"] = str(snapshot)

    source = (

        spark.read

        .option(
            "versionAsOf",
            str(snapshot),
        )

        .table(SOURCE)

        .where(
            F.col("event_month").isin(*MONTHS)
        )
    )

    require(
        "app_version" in source.columns,
        "Expected full source schema",
    )

    expected_counts = category_counts(source)

    require(
        {
            month
            for month, _ in expected_counts
        } == set(MONTHS),
        "Unexpected month coverage",
    )

    expected_records = sum(
        expected_counts.values()
    )

    require(
        expected_records > 0,
        "Experimental source is empty",
    )

    report["expected_records"] = expected_records

    report["months"] = list(MONTHS)

    report["codecs"] = {}

    print(
        f"SOURCE_SNAPSHOT={snapshot} "
        f"EXPECTED_RECORDS={expected_records}"
    )

    for codec in CODECS:

        table = tables[codec]

        report["codecs"][codec] = create_table(
            spark,
            guard,
            source,
            table,
            codec,
        )

        require(
            report["codecs"][codec]
            ["files"]["records"]
            == expected_records,
            f"Physical record count differs: {codec}",
        )

    # Run query measurements before the expensive
    # exact record comparisons.

    report["benchmarks"] = benchmark(
        spark,
        tables,
    )

    for codec in CODECS:

        actual = spark.table(
            tables[codec]
        )

        require(
            actual.schema == source.schema,
            f"Schema differs: {codec}",
        )

        require(
            category_counts(actual)
            == expected_counts,
            f"Category counts differ: {codec}",
        )

        assert_same_rows(
            actual,
            source,
            codec,
        )

    report["record_comparison"] = "PASS"

    report["query_comparison"] = "PASS"

    report["comparison"] = compare(report)


# ---------------------------------------------------------
# Entry point
# ---------------------------------------------------------

def main():

    run_id = (
        "compression_" + uuid4().hex
    )

    report = {

        "run_id": run_id,

        "status": "FAIL",

        "started_utc": datetime.now(
            timezone.utc
        ).isoformat(),
    }

    EVIDENCE.mkdir(exist_ok=True)

    output = EVIDENCE / (
        run_id + ".json"
    )

    try:

        require(
            os.getenv("KK_TRIAL") != "1",
            "Unexpected trial catalog configuration",
        )

        expected_tags = load_baseline()

        with pipeline_access(
            run_id + "_source",
            read_only=True,
        ) as live_guard:

            with pipeline_access(
                run_id,
                read_only=False,
                folder=CONTROL,
            ) as guard:

                spark = build_spark_session(
                    "05A-Compression-Benchmark"
                )

                try:

                    require_warehouse(spark)

                    live_guard.watch(

                        list(expected_tags),

                        lambda table: table_head(
                            spark,
                            table,
                        ),
                    )

                    check_tags(
                        spark,
                        expected_tags,
                    )

                    experiment(
                        spark,
                        guard,
                        report,
                    )

                    check_tags(
                        spark,
                        expected_tags,
                    )

                    live_guard.finish()

                    guard.finish()

                    report["tags_verified"] = len(
                        expected_tags
                    )

                    report[
                        "live_metadata_unchanged"
                    ] = True

                    report["status"] = "SUCCESS"

                    print(
                        "TAGS_VERIFIED=9 "
                        "LIVE_METADATA_STABLE=TRUE"
                    )

                finally:

                    stop_spark_session(spark)

    except BaseException as exc:

        report.update(
            status="FAIL",
            error=(
                f"{type(exc).__name__}: {exc}"
            ),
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

        print(f"EVIDENCE={output}")

        print(
            "STATUS=" + report["status"]
        )

    return (
        0
        if report["status"] == "SUCCESS"
        else 2
    )


if __name__ == "__main__":
    sys.exit(main())