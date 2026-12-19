"""Small Spark checks for the original lab warehouse and month partitions."""

import os
from pathlib import Path


RULES = "business-clock-1-calendar-1"

# Only allow performance-related options through the shared writer.
# Callers cannot override snapshot ownership or isolation guarantees.
ALLOWED_WRITE_OPTIONS = {
    "distribution-mode",
    "target-file-size-bytes",
}


def require_current_rules(spark, table, snapshot):
    """Refuse deltas against an outdated business-rule baseline."""

    if snapshot is None:
        raise ValueError(f"Missing full build for {table}")

    row = (
        spark.table(f"{table}.snapshots")
        .where(f"snapshot_id = {int(snapshot)}")
        .selectExpr("summary['kk_rules']")
        .first()
    )

    if row is None or row[0] != RULES:
        raise ValueError(
            f"{table} needs a verified full build "
            f"with {RULES} before reuse"
        )


def require_warehouse(spark):
    """Prevent accidental writes to an unexpected warehouse."""

    root = Path("/home/jovyan/lake")

    target = root / (
        "05a-trial/warehouse"
        if os.getenv("KK_TRIAL") == "1"
        else "warehouse"
    )

    actual = spark.conf.get(
        "spark.sql.catalog.lake.warehouse"
    )

    if (
        Path(actual.removeprefix("file:")).resolve()
        != target.resolve()
    ):
        raise ValueError(
            f"Unexpected warehouse {actual}, expected {target}"
        )


def require_history(data_dir):
    """Only historical data may publish to lake.curated."""

    if (
        Path(data_dir).resolve()
        != Path("/home/jovyan/data/history")
    ):
        raise ValueError(
            "Only the history dataset may publish to lake.curated"
        )


def current_snapshot(spark, table):
    """Use the current main reference, including after rollback."""

    if not spark.catalog.tableExists(table):
        return None

    spark.catalog.refreshTable(table)

    row = (
        spark.table(f"{table}.refs")
        .where("name = 'main'")
        .selectExpr("count(*) AS matches", "max(snapshot_id) AS sid")
        .first()
    )
    if row["matches"] != 1 or row["sid"] is None:
        raise RuntimeError(f"No unambiguous main snapshot on {table}")
    return str(row["sid"])


def count_in_month(frame, column, month, table):
    """Count records and validate monthly scope in one pass."""

    from pyspark.sql import functions as F

    wrong = ~F.col(column).eqNullSafe(F.lit(month))

    count, bad = frame.agg(
        F.count("*"),
        F.count(F.when(wrong, 1)),
    ).first()

    if bad:
        raise ValueError(
            f"{table}: {bad} rows outside {month}, "
            "including null months"
        )

    return count


class _FileInventory:
    """Keep a fixed metadata snapshot in Spark for Job 05's len and equality checks."""

    def __init__(self, frame):
        from pyspark.storagelevel import StorageLevel

        # Freeze the pre-write file list before any table changes. A lazy read
        # of the current Iceberg metadata could otherwise see the newer files.
        self.frame = frame.localCheckpoint(eager=False, storageLevel=StorageLevel.DISK_ONLY)
        self.size = self.frame.count()

    def __len__(self):
        return self.size

    def __eq__(self, other):
        if not isinstance(other, _FileInventory):
            return NotImplemented
        # For equal-size multisets, containment in one direction proves equality.
        return self.size == other.size and self.frame.exceptAll(other.frame).isEmpty()


def other_files(spark, table, column, month):
    """Check identities of live files outside the target month."""

    from pyspark.sql import functions as F

    files = spark.table(f"{table}.files")

    if column not in files.schema["partition"].dataType.names:
        raise ValueError(
            f"Cannot check {table} without partition field {column}"
        )

    key = (
        F.col("partition")
        .getField(column)
        .cast("string")
    )

    rows = (
        files
        .where(~key.eqNullSafe(F.lit(month)))
        .select(
            "file_path",
            "content",
            "spec_id",
            "record_count",
            "file_size_in_bytes",
            key.alias("month"),
        )
    )

    return _FileInventory(rows)


def write_frame(
    run,
    frame,
    table,
    *,
    overwrite=None,
    append=False,
    create=False,
    partition=None,
    allow_empty_noop=False,
    write_options=None,
):
    """Perform one guarded DataFrameWriterV2 operation."""

    if append == (overwrite is not None):
        raise ValueError(
            "Choose exactly one of append or overwrite"
        )

    options = dict(write_options or {})

    unsupported = set(options) - ALLOWED_WRITE_OPTIONS

    if unsupported:
        raise ValueError(
            f"Unsupported write options: {sorted(unsupported)}"
        )

    before = run.expected[table]

    if before is None and not create:
        raise ValueError(
            f"Missing required table: {table}"
        )

    with run.writing(table):

        writer = (
            frame.writeTo(table)
            .option(
                "snapshot-property.kk_run_id",
                run.run_id,
            )
            .option(
                "snapshot-property.kk_rules",
                RULES,
            )
        )

        for key, value in options.items():
            writer = writer.option(key, str(value))

        if before is None:

            if partition:
                writer = writer.partitionedBy(partition)

            writer.create()

        elif append:

            writer.append()

        else:

            (
                writer
                .option(
                    "isolation-level",
                    "serializable",
                )
                .option(
                    "validate-from-snapshot-id",
                    before,
                )
                .overwrite(overwrite)
            )

    after = run.expected[table]

    if after == before and allow_empty_noop:
        return

    if after == before:
        raise RuntimeError(
            f"No new snapshot for {table}"
        )

    # Detect unexpected intervening commits, including clients
    # that do not cooperate with the pipeline guard.
    row = (
        frame.sparkSession
        .table(f"{table}.snapshots")
        .where(f"snapshot_id = {int(after)}")
        .selectExpr(
            "count(*) AS matches",
            "max(parent_id) AS parent_snapshot",
            "max(summary['kk_run_id']) AS owner_id",
        )
        .first()
    )
    if row["matches"] != 1:
        raise RuntimeError(f"Cannot verify snapshot {after} for {table}")
    parent, owner = row["parent_snapshot"], row["owner_id"]

    parent = None if parent is None else str(parent)

    if parent != before or owner != run.run_id:
        raise RuntimeError(
            f"Unexpected snapshot parent or run ID "
            f"for {table} at {after}"
        )
