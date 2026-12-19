#!/usr/bin/env python3
"""Demonstrate Iceberg maintenance on a disposable table."""

import json
import os
import shutil
import sys

from datetime import datetime, timedelta, timezone
from pathlib import Path
from time import perf_counter
from urllib.parse import unquote, urlsplit
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from common.spark_results import bounded_rows

from common.spark_session import (
    build_spark_session,
    stop_spark_session,
)

from common.iceberg_checks import (
    current_snapshot,
    require_warehouse,
)

from common.write_guard import pipeline_access

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
)


EVIDENCE = ROOT / "evidence"

WAREHOUSE = Path(
    "/home/jovyan/lake/warehouse"
)

CONTROL = Path(
    "/home/jovyan/lake/05a-control/maintenance"
)

NAMESPACE = "lake.maintenance_trial"

LIVE_TAG = "module_5b_baseline"

TRIAL_TAG = "protected_original"

FMT = "%Y-%m-%d %H:%M:%S"

TABLES = tuple(
    "lake.curated." + name
    for name in (
        "fact_clickstream_event",
        "fact_order_line_original",
        "fact_order_line_corrected",
        "finance_correction_audit",
        "dim_product",
        "dim_promotion",
        "source_reconciliation_counts",
        "source_exceptions",
        "fact_promotion_performance",
    )
)

SCHEMA = StructType([
    StructField("record_id", IntegerType(), False),
    StructField("category", StringType(), False),
    StructField("quantity", IntegerType(), False),
])

VERSIONS = {
    "original": [
        (1, "Phones", 10),
        (2, "Fashion", 20),
        (3, "Groceries", 30),
    ],

    "intermediate": [
        (1, "Phones", 11),
        (2, "Fashion", 21),
        (3, "Groceries", 31),
    ],

    "current": [
        (1, "Phones", 12),
        (2, "Fashion", 22),
        (3, "Groceries", 32),
    ],
}


# ---------------------------------------------------------
# General validation
# ---------------------------------------------------------

def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def utc_now():
    return datetime.now(timezone.utc)


def local_path(uri):

    parsed = urlsplit(str(uri))

    check(
        parsed.scheme in ("", "file")
        and not parsed.netloc
        and not parsed.query
        and not parsed.fragment,
        f"Unexpected file URI: {uri}",
    )

    path = Path(unquote(parsed.path))

    check(
        path.is_absolute()
        and path.resolve() == path,
        f"Unsafe file path: {uri}",
    )

    return path


def check_trial_table(table):

    check(
        table.startswith(NAMESPACE + ".")
        and table.count(".") == 2,
        f"Unsafe experimental table: {table}",
    )


# ---------------------------------------------------------
# Live warehouse protection
# ---------------------------------------------------------

def load_baseline():

    document = json.loads(
        (EVIDENCE / "module_5b_baseline.json")
        .read_bytes()
    )

    check(
        document["warehouse"] == str(WAREHOUSE),
        "Unexpected baseline warehouse",
    )

    check(
        document["reconciliation_status"] == "PASS",
        "Baseline reconciliation has not passed",
    )

    check(
        set(document["snapshots"]) == set(TABLES),
        "Unexpected baseline table coverage",
    )

    return {
        table: str(document["snapshots"][table])
        for table in TABLES
    }


def references(spark, table):

    spark.catalog.refreshTable(table)

    return {
        row["name"]: row.asDict()
        for row in bounded_rows(spark.table(
            table + ".refs"
        ), 128)
    }


def check_live_tags(spark, expected):

    for table, snapshot in expected.items():

        refs = references(
            spark,
            table,
        )

        tag = refs.get(LIVE_TAG, {})

        check(
            tag.get("type", "").upper() == "TAG"
            and str(tag.get("snapshot_id")) == snapshot,
            f"Protected baseline changed: {table}",
        )

        exists = (
            spark.table(table + ".snapshots")
            .where(
                F.col("snapshot_id") == int(snapshot)
            )
            .take(1)
        )

        check(
            bool(exists),
            f"Protected snapshot missing: {table}",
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

    check(
        metadata is not None,
        f"Missing table metadata: {table}",
    )

    return json.dumps(
        {
            "metadata": metadata["file"],
            "snapshot": str(
                current_snapshot(spark, table)
            ),
        },
        sort_keys=True,
    )


# ---------------------------------------------------------
# Experimental table inspection
# ---------------------------------------------------------

def table_location(spark, table):

    check_trial_table(table)

    locations = [
        row[1]
        for row in bounded_rows(spark.sql(
            f"DESCRIBE TABLE EXTENDED {table}"
        ), 256)
        if row[0].strip() == "Location"
    ]

    check(
        len(locations) == 1,
        f"Unexpected table location: {table}",
    )

    root = local_path(locations[0])

    expected = (
        WAREHOUSE
        / "maintenance_trial"
        / table.split(".")[-1]
    )

    check(
        root == expected,
        f"Unexpected experimental location: {root}",
    )

    return root


def snapshot_ids(spark, table):

    spark.catalog.refreshTable(table)

    return {
        str(row["snapshot_id"])
        for row in bounded_rows(spark.table(
            table + ".snapshots"
        ).select("snapshot_id"), 128)
    }


def current_files(spark, table):

    return {
        str(local_path(row["file_path"]))
        for row in (
            bounded_rows(
                spark.table(table + ".files")
                .where(F.col("content") == 0)
                .select("file_path"),
                128,
            )
        )
    }


def directory_stats(root):

    files = [
        path
        for path in root.rglob("*")
        if path.is_file()
    ]

    return {
        "files": len(files),
        "bytes": sum(
            path.stat().st_size
            for path in files
        ),
    }


def inspect(spark, table):

    root = table_location(
        spark,
        table,
    )

    data = root / "data"

    check(
        data.is_dir(),
        "Experimental data directory missing",
    )

    stats = (
        spark.table(table + ".files")
        .where(F.col("content") == 0)
        .agg(
            F.count("*").alias("files"),

            F.coalesce(
                F.sum("file_size_in_bytes"),
                F.lit(0),
            ).alias("bytes"),

            F.coalesce(
                F.sum("record_count"),
                F.lit(0),
            ).alias("records"),
        )
        .first()
        .asDict()
    )

    return {
        "main": str(
            current_snapshot(spark, table)
        ),

        "snapshots": sorted(
            snapshot_ids(spark, table)
        ),

        "references": references(
            spark,
            table,
        ),

        "current_files": sorted(
            current_files(spark, table)
        ),

        "live_file_stats": stats,

        "data_directory": str(data),

        "physical_data_directory":
            directory_stats(data),

        "physical_table_directory":
            directory_stats(root),
    }


# ---------------------------------------------------------
# Record validation
# ---------------------------------------------------------

def read_records(
    spark,
    table,
    snapshot=None,
):

    if snapshot is None:

        frame = spark.table(table)

    else:

        frame = (
            spark.read
            .option("versionAsOf", str(snapshot))
            .table(table)
        )

    return [
        tuple(row)
        for row in (
            bounded_rows(
                frame.select(
                    "record_id",
                    "category",
                    "quantity",
                )
                .orderBy("record_id"),
                16,
            )
        )
    ]


def check_records(
    spark,
    table,
    version,
    snapshot=None,
):

    actual = read_records(
        spark,
        table,
        snapshot,
    )

    expected = sorted(
        VERSIONS[version]
    )

    check(
        actual == expected,
        f"Record comparison failed: {version}",
    )

    print(
        f"RECORD_COMPARISON={version} PASS"
    )

    return actual


def check_trial_tag(
    spark,
    table,
    snapshot,
):

    refs = references(
        spark,
        table,
    )

    tag = refs.get(TRIAL_TAG, {})

    check(
        tag.get("type", "").upper() == "TAG"
        and str(tag.get("snapshot_id")) == snapshot,
        "Experimental protected tag changed",
    )

    check(
        snapshot in snapshot_ids(spark, table),
        "Experimental protected snapshot missing",
    )


# ---------------------------------------------------------
# Create experimental snapshots
# ---------------------------------------------------------

def write_version(
    spark,
    guard,
    table,
    version,
    create=False,
):

    check_trial_table(table)

    frame = spark.createDataFrame(
        VERSIONS[version],
        schema=SCHEMA,
    )

    with guard.writing(table):

        writer = (
            frame.coalesce(1)
            .writeTo(table)
            .option(
                "snapshot-property.kk_run_id",
                guard.run_id,
            )
        )

        if create:

            (
                writer
                .using("iceberg")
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
                    "zstd",
                )
                .create()
            )

        else:

            writer.overwrite(
                F.lit(True)
            )

    spark.catalog.refreshTable(table)

    snapshot = current_snapshot(
        spark,
        table,
    )

    check(
        snapshot is not None,
        f"Snapshot missing: {version}",
    )

    snapshot = str(snapshot)

    check_records(
        spark,
        table,
        version,
        snapshot,
    )

    print(
        f"VERSION={version} "
        f"SNAPSHOT={snapshot}"
    )

    return snapshot


def create_protected_tag(
    spark,
    guard,
    table,
    snapshot,
):

    check_trial_table(table)

    check(
        snapshot.isdigit(),
        "Invalid snapshot ID",
    )

    with guard.writing(table):

        spark.sql(
            f"""
            ALTER TABLE {table}
            CREATE TAG {TRIAL_TAG}
            AS OF VERSION {snapshot}
            """
        )

    check_trial_tag(
        spark,
        table,
        snapshot,
    )


# ---------------------------------------------------------
# Iceberg procedure execution
# ---------------------------------------------------------

def call_procedure(
    spark,
    table,
    procedure,
    options,
):

    check_trial_table(table)

    check(
        procedure in (
            "expire_snapshots",
            "remove_orphan_files",
        ),
        f"Unsupported procedure: {procedure}",
    )

    name = table.removeprefix("lake.")

    statement = (
        f"CALL lake.system.{procedure}("
        f"table => '{name}', "
        f"{options})"
    )

    return [
        row.asDict(recursive=True)
        for row in bounded_rows(spark.sql(
            statement
        ), 128)
    ]


# ---------------------------------------------------------
# Snapshot expiration demonstration
# ---------------------------------------------------------

def demonstrate_expiration(
    spark,
    guard,
    table,
    versions,
    report,
):

    original = versions["original"]
    intermediate = versions["intermediate"]
    current = versions["current"]

    before = inspect(
        spark,
        table,
    )

    report["expiration"] = {
        "before": before,
    }

    check(
        set(before["snapshots"])
        == set(versions.values()),
        "Unexpected snapshot history",
    )

    check(
        before["main"] == current,
        "Unexpected current snapshot",
    )

    check(
        set(before["references"])
        == {"main", TRIAL_TAG},
        "Unexpected experimental references",
    )

    check_trial_tag(
        spark,
        table,
        original,
    )

    check_records(
        spark,
        table,
        "original",
        original,
    )

    check_records(
        spark,
        table,
        "intermediate",
        intermediate,
    )

    check_records(
        spark,
        table,
        "current",
        current,
    )

    # Explicit snapshot selection is used instead
    # of weakening the live seven-day age policy.

    report["expiration"]["planned_snapshot"] = (
        intermediate
    )

    print(
        "EXPIRATION_PREVIEW "
        f"REMOVE={intermediate} "
        f"RETAIN_TAG={original} "
        f"RETAIN_MAIN={current}"
    )

    check(
        inspect(spark, table) == before,
        "Experimental state changed after preview",
    )

    start = perf_counter()

    with guard.writing(table):

        result = call_procedure(
            spark,
            table,
            "expire_snapshots",
            (
                "snapshot_ids => "
                f"ARRAY({intermediate}L)"
            ),
        )

    elapsed = perf_counter() - start

    after = inspect(
        spark,
        table,
    )

    report["expiration"].update(
        result=result,
        seconds=elapsed,
        after=after,
    )

    check(
        set(after["snapshots"])
        == {original, current},
        "Unexpected snapshots after expiration",
    )

    check(
        before["main"] == after["main"],
        "Current snapshot changed during expiration",
    )

    check(
        before["current_files"]
        == after["current_files"],
        "Current data files changed",
    )

    check(
        before["live_file_stats"]
        == after["live_file_stats"],
        "Current file statistics changed",
    )

    check_trial_tag(
        spark,
        table,
        original,
    )

    check_records(
        spark,
        table,
        "original",
        original,
    )

    check_records(
        spark,
        table,
        "current",
    )

    reclaimed = (
        before["physical_data_directory"]["bytes"]
        - after["physical_data_directory"]["bytes"]
    )

    report["expiration"].update(
        expired_snapshots=1,
        reclaimed_data_bytes=reclaimed,
        status="PASS",
    )

    print(
        f"EXPIRATION_RESULT={result}"
    )

    print(
        "SNAPSHOT_EXPIRATION "
        f"BEFORE={len(before['snapshots'])} "
        f"AFTER={len(after['snapshots'])} "
        f"RECLAIMED_DATA_BYTES={reclaimed} "
        f"SECONDS={elapsed:.3f}"
    )

    print("SNAPSHOT_EXPIRATION=PASS")


# ---------------------------------------------------------
# Orphan cleanup demonstration
# ---------------------------------------------------------

def orphan_candidates(
    spark,
    table,
    data,
    cutoff,
    dry_run,
):

    result = call_procedure(
        spark,
        table,
        "remove_orphan_files",
        (
            f"location => 'file:{data}', "
            f"older_than => TIMESTAMP '{cutoff}', "
            f"dry_run => {str(dry_run).lower()}"
        ),
    )

    paths = {
        str(
            local_path(
                row["orphan_file_location"]
            )
        )
        for row in result
    }

    for name in paths:

        path = Path(name)

        check(
            data in path.parents
            and path.suffix == ".parquet",
            f"Unsafe orphan candidate: {path}",
        )

    return paths


def demonstrate_orphans(
    spark,
    guard,
    table,
    versions,
    report,
):

    before = inspect(
        spark,
        table,
    )

    data = Path(
        before["data_directory"]
    )

    original = versions["original"]

    check(
        len(before["current_files"]) > 0,
        "No committed data file available",
    )

    source_file = Path(
        before["current_files"][0]
    )

    check(
        source_file.is_file()
        and data in source_file.parents,
        "Unexpected source data file",
    )

    orphan = data / (
        "simulated_orphan_"
        + uuid4().hex
        + ".parquet"
    )

    check(
        not orphan.exists(),
        "Orphan test file already exists",
    )

    # Create a valid but unreferenced Parquet file.
    # This simulates the residue of an uncommitted
    # write without killing a real pipeline.

    with guard.writing(table):

        shutil.copyfile(
            source_file,
            orphan,
        )

        # Backdate only the disposable orphan so
        # the normal seven-day cutoff can be used.

        old_time = (
            utc_now()
            - timedelta(days=8)
        ).timestamp()

        os.utime(
            orphan,
            (old_time, old_time),
        )

    orphan_bytes = orphan.stat().st_size

    cutoff = (
        utc_now()
        - timedelta(days=7)
    ).strftime(FMT)

    report["orphan_cleanup"] = {
        "before_simulation": before,
        "simulated_file": str(orphan),
        "simulated_file_bytes": orphan_bytes,
        "cutoff_utc": cutoff,
    }

    print(
        f"SIMULATED_ORPHAN={orphan}"
    )

    print(
        f"SIMULATED_ORPHAN_BYTES={orphan_bytes}"
    )

    preview = orphan_candidates(
        spark,
        table,
        data,
        cutoff,
        dry_run=True,
    )

    report["orphan_cleanup"]["preview"] = (
        sorted(preview)
    )

    check(
        preview == {str(orphan)},
        (
            "Unexpected orphan candidates: "
            f"{preview}"
        ),
    )

    check(
        orphan.is_file(),
        "Preview unexpectedly deleted the orphan",
    )

    print(
        f"ORPHAN_PREVIEW_COUNT={len(preview)}"
    )

    before_cleanup = inspect(
        spark,
        table,
    )

    report["orphan_cleanup"][
        "before_cleanup"
    ] = before_cleanup

    check(
        before_cleanup["main"] == before["main"]
        and before_cleanup["current_files"]
        == before["current_files"],
        "Committed state changed during simulation",
    )

    check(
        orphan_candidates(
            spark,
            table,
            data,
            cutoff,
            dry_run=True,
        ) == preview,
        "Orphan preview changed",
    )

    start = perf_counter()

    with guard.writing(table):

        deleted = orphan_candidates(
            spark,
            table,
            data,
            cutoff,
            dry_run=False,
        )

    elapsed = perf_counter() - start

    check(
        deleted == preview,
        "Unexpected files reported as deleted",
    )

    check(
        not orphan.exists(),
        "Simulated orphan was not removed",
    )

    remaining = orphan_candidates(
        spark,
        table,
        data,
        cutoff,
        dry_run=True,
    )

    check(
        not remaining,
        "Orphan candidates remain",
    )

    after = inspect(
        spark,
        table,
    )

    check(
        before_cleanup["main"] == after["main"],
        "Current snapshot changed during cleanup",
    )

    check(
        before_cleanup["snapshots"]
        == after["snapshots"],
        "Snapshot history changed during cleanup",
    )

    check(
        before_cleanup["current_files"]
        == after["current_files"],
        "Committed files changed during cleanup",
    )

    check(
        before_cleanup["live_file_stats"]
        == after["live_file_stats"],
        "Current file statistics changed",
    )

    check(
        all(
            Path(path).is_file()
            for path in after["current_files"]
        ),
        "A committed data file is missing",
    )

    check_trial_tag(
        spark,
        table,
        original,
    )

    check_records(
        spark,
        table,
        "original",
        original,
    )

    check_records(
        spark,
        table,
        "current",
    )

    reclaimed = (
        before_cleanup[
            "physical_data_directory"
        ]["bytes"]
        - after[
            "physical_data_directory"
        ]["bytes"]
    )

    check(
        reclaimed == orphan_bytes,
        "Unexpected physical storage change",
    )

    report["orphan_cleanup"].update(
        deleted=sorted(deleted),
        remaining_candidates=sorted(remaining),
        after=after,
        reclaimed_data_bytes=reclaimed,
        seconds=elapsed,
        status="PASS",
    )

    print(
        "ORPHAN_CLEANUP "
        f"DELETED={len(deleted)} "
        f"REMAINING={len(remaining)} "
        f"RECLAIMED_DATA_BYTES={reclaimed} "
        f"SECONDS={elapsed:.3f}"
    )

    print("ORPHAN_CLEANUP=PASS")


# ---------------------------------------------------------
# Controlled experiment
# ---------------------------------------------------------

def experiment(
    spark,
    guard,
    report,
):

    require_warehouse(spark)

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC",
    )

    suffix = uuid4().hex[:12]

    table = (
        f"{NAMESPACE}."
        f"maintenance_{suffix}"
    )

    check_trial_table(table)

    report["table"] = table

    report["spark_application_id"] = (
        spark.sparkContext.applicationId
    )

    report["spark_version"] = spark.version

    report["experimental_policy"] = {
        "expiration": (
            "Explicitly expire one unprotected "
            "experimental snapshot"
        ),

        "orphan_cutoff_days": 7,

        "simulated_orphan_age_days": 8,

        "live_retention_policy_changed": False,
    }

    spark.sql(
        f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}"
    )

    check(
        not spark.catalog.tableExists(table),
        "Experimental table already exists",
    )

    guard.watch(
        [table],
        lambda name: table_head(
            spark,
            name,
        ),
    )

    versions = {}

    versions["original"] = write_version(
        spark,
        guard,
        table,
        "original",
        create=True,
    )

    create_protected_tag(
        spark,
        guard,
        table,
        versions["original"],
    )

    versions["intermediate"] = write_version(
        spark,
        guard,
        table,
        "intermediate",
    )

    versions["current"] = write_version(
        spark,
        guard,
        table,
        "current",
    )

    check(
        len(set(versions.values())) == 3,
        "Expected three distinct snapshots",
    )

    report["versions"] = versions

    demonstrate_expiration(
        spark,
        guard,
        table,
        versions,
        report,
    )

    demonstrate_orphans(
        spark,
        guard,
        table,
        versions,
        report,
    )

    report["final_state"] = inspect(
        spark,
        table,
    )

    report["record_comparison"] = "PASS"


# ---------------------------------------------------------
# Entry point
# ---------------------------------------------------------

def main():

    run_id = (
        "maintenance_demo_"
        + uuid4().hex
    )

    EVIDENCE.mkdir(exist_ok=True)

    output = EVIDENCE / (
        run_id + ".json"
    )

    report = {
        "run_id": run_id,
        "status": "FAIL",
        "started_utc": utc_now().isoformat(),
    }

    print(
        f"RUN_ID={run_id}",
        flush=True,
    )

    try:

        check(
            os.getenv("KK_TRIAL") != "1",
            "Unexpected trial catalog configuration",
        )

        expected_tags = load_baseline()

        with pipeline_access(
            run_id + "_live",
            read_only=True,
        ) as live_guard:

            with pipeline_access(
                run_id,
                read_only=False,
                folder=CONTROL,
            ) as guard:

                spark = build_spark_session(
                    "05A-Maintenance-Demonstration"
                )

                try:

                    require_warehouse(spark)

                    live_guard.watch(
                        list(TABLES),
                        lambda table: table_head(
                            spark,
                            table,
                        ),
                    )

                    check_live_tags(
                        spark,
                        expected_tags,
                    )

                    experiment(
                        spark,
                        guard,
                        report,
                    )

                    check_live_tags(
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

        report["finished_utc"] = (
            utc_now().isoformat()
        )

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

    return 0


if __name__ == "__main__":
    sys.exit(main())