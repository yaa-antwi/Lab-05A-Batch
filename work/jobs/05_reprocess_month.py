#!/usr/bin/env python3
"""Job 05: selectively reprocess one Kloud Kart business month.

A dry run is the default. Use --apply to publish the prepared changes.

Job 04 remains the authority for source schemas and business
transformations. This job uses its functions and only replaces the
selected business-month partitions.

Raw sources, reference dimensions and row-level reconciliation remain
untouched.
"""

import argparse
import importlib.util
import json
import os
import sys
import tempfile
import time
from datetime import date, datetime
from pathlib import Path
from urllib.parse import unquote, urlparse

WORK_ROOT = Path(__file__).resolve().parents[1]
JOB04_PATH = Path(__file__).resolve().with_name(
    "04_build_curated_tables.py"
)
MANIFEST_PATH = WORK_ROOT / "indexes" / (
    "trial_source_manifest.json" if os.getenv("KK_TRIAL") == "1" else "source_file_manifest.json"
)

sys.path.insert(0, str(WORK_ROOT))

from common.spark_results import bounded_rows

from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel

from common.config import DATA_DIR
from common.inventory import check_inventory, inventory
from common.source_readers import read_clickstream, read_orders, read_reference_data
from common import schemas
from common.promotion_rules import (
    add_lift, business_time, promotion_windows,
)
from common.run_logging import run_log
from common.write_guard import pipeline_access
from common.iceberg_checks import (
    count_in_month, current_snapshot, other_files, require_current_rules,
    require_history, require_warehouse, write_frame,
)
from common.spark_session import (
    build_spark_session,
    stop_spark_session,
)


# ---------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------

CATALOG = "lake"
NAMESPACE = "curated"


TABLES = {
    "events": f"{CATALOG}.{NAMESPACE}.fact_clickstream_event",
    "order_history": (
        f"{CATALOG}.{NAMESPACE}.fact_order_line_original"
    ),
    "corrected_orders": (
        f"{CATALOG}.{NAMESPACE}.fact_order_line_corrected"
    ),
    "finance_audit": (
        f"{CATALOG}.{NAMESPACE}.finance_correction_audit"
    ),
    "reconciliation": (
        f"{CATALOG}.{NAMESPACE}.source_reconciliation_counts"
    ),
    "exceptions": (
        f"{CATALOG}.{NAMESPACE}.source_exceptions"
    ),
    "promotion_performance": (
        f"{CATALOG}.{NAMESPACE}.fact_promotion_performance"
    ),
}

SOURCE_TIMESTAMP_COLUMNS = {
    "legacy_clickstream": "event_ts",
    "platform_clickstream": "event_ts",
    "legacy_orders": "order_ts",
    "platform_orders": "order_ts",
}

PARTITION_COLUMNS = {
    "events": "event_month",
    "order_history": "order_month",
    "corrected_orders": "order_month",
    "finance_audit": "affected_order_month",
    "reconciliation": "business_month",
    "exceptions": "business_month",
}


# ---------------------------------------------------------------------
# Job 04 loader and arguments
# ---------------------------------------------------------------------

def load_job04():
    if not JOB04_PATH.is_file():
        raise FileNotFoundError(
            f"Job 04 was not found: {JOB04_PATH}"
        )

    spec = importlib.util.spec_from_file_location(
        "job04_curated_tables",
        JOB04_PATH,
    )

    if spec is None or spec.loader is None:
        raise ImportError(
            f"Could not load Job 04: {JOB04_PATH}"
        )

    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    return module


def parse_args():
    parser = argparse.ArgumentParser(
        description="Reprocess one Kloud Kart business month."
    )

    parser.add_argument(
        "year",
        nargs="?",
        type=int,
        help="Business year, for example 2025.",
    )

    parser.add_argument(
        "month",
        nargs="?",
        type=int,
        help="Business month from 1 to 12.",
    )

    parser.add_argument(
        "--prepare-manifest",
        action="store_true",
        help="Build the source-file timestamp manifest.",
    )

    parser.add_argument(
        "--apply",
        action="store_true",
        help="Commit the prepared Iceberg updates.",
    )

    return parser.parse_args()


def target_month_bounds(year, month):
    if month < 1 or month > 12:
        raise ValueError("Month must be between 1 and 12.")

    first = date(year, month, 1)

    if month == 12:
        next_month = date(year + 1, 1, 1)
    else:
        next_month = date(year, month + 1, 1)

    if (
        first < date(2024, 10, 1)
        or first > date(2026, 9, 1)
    ):
        raise ValueError(
            "Target month must be within 2024-10 to 2026-09."
        )

    return (
        first.strftime("%Y-%m"),
        first.isoformat(),
        next_month.isoformat(),
    )


# ---------------------------------------------------------------------
# Source-file manifest
# ---------------------------------------------------------------------

def source_path(value):
    """Convert Spark input_file_name URI to a mounted local path."""
    if value.startswith("file:"):
        return unquote(urlparse(value).path)

    return value


def build_manifest(spark, job04, logger):
    """Scan the sources once and record each file's timestamp range."""
    logger.info(
        "MANIFEST_BUILD_START path=%s",
        MANIFEST_PATH,
    )

    original_files = inventory(DATA_DIR)
    sources = job04.load_sources(spark)
    records = []

    for source_name, timestamp_column in SOURCE_TIMESTAMP_COLUMNS.items():
        frame = sources[source_name]
        if timestamp_column == "order_ts":
            frame = frame.withColumn("order_ts", business_time())

        job04.require_columns(
            frame,
            ["source_file", timestamp_column],
            source_name,
        )

        grouped = (
            frame
            .groupBy("source_file")
            .agg(
                F.count(F.lit(1)).alias("row_count"),
                F.min(
                    F.col(timestamp_column).cast("timestamp")
                ).alias("min_ts"),
                F.max(
                    F.col(timestamp_column).cast("timestamp")
                ).alias("max_ts"),
            )
        )

        # Export only the per-file index. The local Spark lab shares this path.
        MANIFEST_PATH.parent.mkdir(parents=True, exist_ok=True)
        before = len(records)
        with tempfile.TemporaryDirectory(dir=MANIFEST_PATH.parent) as scratch:
            parts = Path(scratch).resolve() / "summary"
            (grouped.coalesce(8).write
                .option("compression", "none")
                .option("timestampFormat", "yyyy-MM-dd HH:mm:ss.SSSSSS")
                .option("timeZone", "UTC")
                .option("ignoreNullFields", "false")
                .json(parts.as_uri()))
            for part in sorted(parts.glob("part-*.json*")):
                with part.open(encoding="utf-8") as handle:
                    for line in handle:
                        row = json.loads(line)
                        if row["source_file"]:
                            records.append({
                                **row,
                                "source_name": source_name,
                                "local_path": source_path(row["source_file"]),
                            })

        logger.info(
            "MANIFEST_SOURCE source=%s files=%s",
            source_name,
            len(records) - before,
        )

    if not records:
        raise ValueError(
            "Manifest build found no source files."
        )

    MANIFEST_PATH.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    check_inventory(original_files, inventory(DATA_DIR))
    payload = {
        "inventory": original_files,
        "dataset_dir": str(DATA_DIR),
        "built_at_utc": datetime.utcnow().isoformat(
            timespec="seconds"
        ),
        "files": records,
    }

    temporary = MANIFEST_PATH.with_suffix(".tmp")

    temporary.write_text(
        json.dumps(payload, indent=2),
        encoding="utf-8",
    )

    temporary.replace(MANIFEST_PATH)

    logger.info(
        "MANIFEST_BUILD_COMPLETE files=%s",
        len(records),
    )


def load_manifest():
    if not MANIFEST_PATH.is_file():
        raise FileNotFoundError(
            f"Source manifest is missing: {MANIFEST_PATH}. "
            "Run Job 05 with --prepare-manifest first."
        )

    payload = json.loads(
        MANIFEST_PATH.read_text(encoding="utf-8")
    )

    if payload.get("dataset_dir") != str(DATA_DIR):
        raise ValueError(
            "Manifest DATA_DIR does not match the current dataset."
        )

    original = payload.get("inventory")
    check_inventory(original, inventory(DATA_DIR))
    paths = [item["local_path"] for item in payload["files"]]
    expected = {path for path in original if Path(path).is_relative_to(DATA_DIR / "orders")
                or Path(path).is_relative_to(DATA_DIR / "clickstream")}
    if len(set(paths)) != len(paths) or set(paths) != expected:
        raise ValueError("Manifest records do not cover the source files exactly once")
    return payload["files"], original


def select_manifest_files(
    manifest,
    month_start,
    month_end_exclusive,
):
    """Select files by business timestamp range, not folder name."""
    start_dt = datetime.fromisoformat(month_start)
    end_dt = datetime.fromisoformat(month_end_exclusive)

    selected = {
        name: []
        for name in SOURCE_TIMESTAMP_COLUMNS
    }

    for item in manifest:
        source_name = item["source_name"]

        if source_name not in selected:
            raise ValueError(f"Unknown source in manifest: {source_name}")

        if not item["min_ts"] or not item["max_ts"]:
            raise ValueError(f"Missing timestamp bounds: {item['local_path']}")

        minimum = datetime.fromisoformat(item["min_ts"])
        maximum = datetime.fromisoformat(item["max_ts"])

        if minimum < end_dt and maximum >= start_dt:
            selected[source_name].append(
                Path(item["local_path"])
            )

    for source_name in selected:
        selected[source_name] = sorted(
            set(selected[source_name])
        )

    return selected


# ---------------------------------------------------------------------
# Read only the selected source files
# ---------------------------------------------------------------------

def read_selected_sources(spark, selected):
    """Pass file lists explicitly. Empty source formats keep their exact schema."""
    sources = read_reference_data(spark)
    paths = selected["legacy_orders"] + selected["platform_orders"]
    if paths:
        sources.update(read_orders(spark, files=paths))

    for name in ("legacy", "platform"):
        stream = f"{name}_clickstream"
        orders = f"{name}_orders"
        if selected[stream]:
            sources[stream] = read_clickstream(spark, name, files=selected[stream])
        else:
            sources[stream] = (spark.createDataFrame([], schemas.SCHEMAS[f"clickstream_{name}"])
                               .withColumn("source_file", F.lit(None).cast("string")))
        if orders not in sources:
            sources[orders] = (spark.createDataFrame([], schemas.SCHEMAS[f"orders_{name}"])
                               .withColumn("source_file", F.lit(None).cast("string"))
                               .withColumn("export_date", F.lit(None).cast("date")))
    return sources


def filter_business_month(
    frame,
    timestamp_column,
    start,
    end_exclusive,
):
    timestamp = (business_time() if timestamp_column == "order_ts"
                 else F.col(timestamp_column).cast("timestamp"))

    return frame.filter(
        (timestamp >= F.lit(start).cast("timestamp"))
        & (
            timestamp
            < F.lit(end_exclusive).cast("timestamp")
        )
    )


# ---------------------------------------------------------------------
# Iceberg validation and metadata
# ---------------------------------------------------------------------

def require_tables(spark):
    missing = [
        name
        for name in TABLES.values()
        if not spark.catalog.tableExists(name)
    ]

    if missing:
        raise ValueError(
            "Run and validate Job 04 first. Missing: "
            + ", ".join(missing)
        )


def align_schema(spark, frame, table):
    expected = spark.table(table).columns
    actual = frame.columns

    if set(expected) != set(actual):
        raise ValueError(
            f"Schema mismatch for {table}; "
            f"missing={sorted(set(expected) - set(actual))}; "
            f"unexpected={sorted(set(actual) - set(expected))}"
        )

    if table == TABLES["promotion_performance"]:
        return frame.select(*[
            F.col(field.name).cast(field.dataType).alias(field.name)
            for field in spark.table(table).schema
        ])
    return frame.select(*expected)


def capture_unaffected_files(spark, month_key, logger):
    result = {}
    for name, column in PARTITION_COLUMNS.items():
        result[name] = other_files(spark, TABLES[name], column, month_key)
        logger.info("UNAFFECTED_FILES table=%s files=%s", name, len(result[name]))
    return result


def verify_unaffected_files(
    before,
    after,
):
    problems = []

    for name in before:
        if before[name] != after[name]:
            problems.append(name)

    if problems:
        raise ValueError(
            "Files outside the target month changed: "
            + ", ".join(problems)
        )


def verify_partition(
    spark,
    table,
    partition_column,
    month,
    expected,
    logger,
):
    actual = (
        spark.table(table)
        .filter(F.col(partition_column) == month)
        .count()
    )

    logger.info(
        "READBACK table=%s month=%s expected=%s actual=%s",
        table,
        month,
        expected,
        actual,
    )

    if actual != expected:
        raise ValueError(
            f"Read-back mismatch for {table}: "
            f"expected {expected}, got {actual}."
        )


def log_month_reconciliation(
    sources,
    reconciliation,
    finance_target,
    logger,
):
    totals = {
        row["source_name"]: row["total"]
        for row in (
            bounded_rows(
                reconciliation
                .groupBy("source_name")
                .agg(F.sum("row_count").alias("total")),
                8,
            )
        )
    }

    source_names = [
        "legacy_clickstream",
        "platform_clickstream",
        "legacy_orders",
        "platform_orders",
    ]

    problems = []
    expected_finance = finance_target.count()
    if totals.get("finance_corrections", 0) != expected_finance:
        problems.append(f"Finance target mismatch: expected {expected_finance}")

    for source_name in source_names:
        raw_count = sources[source_name].count()

        accounted = totals.get(source_name, 0)

        logger.info(
            "MONTH_RAW_VS_RECON source=%s raw=%s accounted=%s",
            source_name,
            f"{raw_count:,}",
            f"{accounted:,}",
        )

        if raw_count != accounted:
            problems.append(
                f"{source_name}: raw={raw_count:,}, "
                f"accounted={accounted:,}"
            )

    if problems:
        raise ValueError(
            "Monthly source reconciliation failed: "
            + "; ".join(problems)
        )


# ---------------------------------------------------------------------
# Promotion metrics
# ---------------------------------------------------------------------

def add_window_dates(windows):
    return windows.withColumn(
        "join_date",
        F.explode(
            F.sequence(
                F.to_date("window_start"),
                F.to_date(
                    F.expr(
                        "window_end - INTERVAL 1 SECOND"
                    )
                ),
            )
        ),
    )


def metrics_for_windows(
    events,
    orders,
    windows,
    group_columns,
):
    """Calculate the five promotion metrics for supplied windows."""
    keys = [
        F.col(f"w.{name}").alias(name)
        for name in group_columns
    ]

    joined_windows = add_window_dates(windows)

    event_metrics = (
        events
        .filter(
            F.col("event_type").isin(
                "page_view",
                "cart_add",
                "purchase",
            )
        )
        .alias("e")
        .join(
            F.broadcast(joined_windows).alias("w"),
            (
                F.col("e.event_date") == F.col("w.join_date")
            )
            & (
                F.col("e.event_ts") >= F.col("w.window_start")
            )
            & (
                F.col("e.event_ts") < F.col("w.window_end")
            )
            & (
                (F.col("w.category") == "ALL")
                | (
                    F.col("e.category")
                    == F.col("w.category")
                )
            ),
            "inner",
        )
        .groupBy(*keys)
        .agg(
            F.sum(
                F.when(
                    F.col("e.event_type") == "page_view",
                    1,
                ).otherwise(0)
            ).alias("views"),
            F.sum(
                F.when(
                    F.col("e.event_type") == "cart_add",
                    1,
                ).otherwise(0)
            ).alias("cart_adds"),
            F.sum(
                F.when(
                    F.col("e.event_type") == "purchase",
                    1,
                ).otherwise(0)
            ).alias("purchases"),
        )
    )

    order_metrics = (
        orders
        .filter(F.col("status") != "cancelled")
        .alias("o")
        .join(
            F.broadcast(joined_windows).alias("w"),
            (
                F.col("o.order_date") == F.col("w.join_date")
            )
            & (
                F.col("o.order_ts") >= F.col("w.window_start")
            )
            & (
                F.col("o.order_ts") < F.col("w.window_end")
            )
            & (
                (F.col("w.category") == "ALL")
                | (
                    F.col("o.category")
                    == F.col("w.category")
                )
            ),
            "inner",
        )
        .groupBy(*keys)
        .agg(
            F.countDistinct("o.order_id").alias("orders"),
            F.sum("o.net_revenue_ghs").alias(
                "net_revenue_ghs"
            ),
        )
    )

    base = windows.select(*group_columns).distinct()

    return (
        base
        .join(event_metrics, group_columns, "left")
        .join(order_metrics, group_columns, "left")
        .fillna(
            0,
            subset=[
                "views",
                "cart_adds",
                "purchases",
                "orders",
                "net_revenue_ghs",
            ],
        )
    )


def metric_delta(
    old_frame,
    new_frame,
    windows,
    group_columns,
):
    metric_columns = [
        "views",
        "cart_adds",
        "purchases",
        "orders",
        "net_revenue_ghs",
    ]

    old_metrics = metrics_for_windows(
        old_frame[0],
        old_frame[1],
        windows,
        group_columns,
    ).alias("o")

    new_metrics = metrics_for_windows(
        new_frame[0],
        new_frame[1],
        windows,
        group_columns,
    ).alias("n")

    condition = None

    for key in group_columns:
        part = F.col(f"n.{key}") == F.col(f"o.{key}")
        condition = (
            part
            if condition is None
            else condition & part
        )

    joined = new_metrics.join(
        old_metrics,
        condition,
        "full",
    )

    selected = [
        F.coalesce(
            F.col(f"n.{key}"),
            F.col(f"o.{key}"),
        ).alias(key)
        for key in group_columns
    ]

    for metric in metric_columns:
        selected.append(
            (
                F.coalesce(F.col(f"n.{metric}"), F.lit(0))
                - F.coalesce(F.col(f"o.{metric}"), F.lit(0))
            ).alias(metric)
        )

    return joined.select(*selected)


def update_promotion_performance(
    spark,
    promotions,
    old_events,
    old_orders,
    new_events,
    new_orders,
    target_start,
    target_end,
):
    """Apply this month's metric changes to the stored global result."""
    month_start = F.lit(target_start).cast("timestamp")
    month_end = F.lit(target_end).cast("timestamp")

    actual, ordinary = promotion_windows(spark, promotions)
    overlaps = (F.col("window_start") < month_end) & (F.col("window_end") > month_start)
    actual_windows = actual.where(overlaps)
    candidates = ordinary.where(overlaps)
    old_pair = old_events, old_orders.withColumn("order_ts", business_time())
    new_pair = new_events, new_orders.withColumn("order_ts", business_time())

    actual_delta = metric_delta(
        old_pair,
        new_pair,
        actual_windows,
        ["promo_code"],
    )

    baseline_window_delta = metric_delta(
        old_pair,
        new_pair,
        candidates,
        ["promo_code", "candidate_date"],
    )

    baseline_delta = (
        baseline_window_delta
        .groupBy("promo_code")
        .agg(*[
            F.sum(name).alias(name)
            for name in [
                "views",
                "cart_adds",
                "purchases",
                "orders",
                "net_revenue_ghs",
            ]
        ])
    )

    performance = spark.table(
        TABLES["promotion_performance"]
    )

    actual_renamed = (
        actual_delta
        .withColumnRenamed("views", "_d_promotion_views")
        .withColumnRenamed(
            "cart_adds",
            "_d_promotion_cart_adds",
        )
        .withColumnRenamed(
            "purchases",
            "_d_promotion_purchases",
        )
        .withColumnRenamed(
            "orders",
            "_d_promotion_orders",
        )
        .withColumnRenamed(
            "net_revenue_ghs",
            "_d_promotion_revenue",
        )
    )

    baseline_renamed = (
        baseline_delta
        .withColumnRenamed("views", "_d_base_views")
        .withColumnRenamed(
            "cart_adds",
            "_d_base_cart_adds",
        )
        .withColumnRenamed(
            "purchases",
            "_d_base_purchases",
        )
        .withColumnRenamed(
            "orders",
            "_d_base_orders",
        )
        .withColumnRenamed(
            "net_revenue_ghs",
            "_d_base_revenue",
        )
    )

    performance = (
        performance
        .join(actual_renamed, "promo_code", "left")
        .join(baseline_renamed, "promo_code", "left")
    )

    actual_map = {
        "promotion_views": "_d_promotion_views",
        "promotion_cart_adds": "_d_promotion_cart_adds",
        "promotion_purchases": "_d_promotion_purchases",
        "promotion_orders": "_d_promotion_orders",
        "promotion_net_revenue_ghs": "_d_promotion_revenue",
    }

    for column, delta in actual_map.items():
        performance = performance.withColumn(
            column,
            F.col(column)
            + F.coalesce(F.col(delta), F.lit(0)),
        )

    baseline_map = {
        "baseline_views_per_window": "_d_base_views",
        "baseline_cart_adds_per_window": "_d_base_cart_adds",
        "baseline_purchases_per_window": "_d_base_purchases",
        "baseline_orders_per_window": "_d_base_orders",
        "baseline_net_revenue_per_window": "_d_base_revenue",
    }

    count = F.col("comparable_window_count")

    for column, delta in baseline_map.items():
        total = (
            F.coalesce(F.col(column), F.lit(0)) * count
            + F.coalesce(F.col(delta), F.lit(0))
        )

        performance = performance.withColumn(
            column,
            F.when(F.coalesce(F.col(delta), F.lit(0)) == 0, F.col(column))
            .when(count > 0, total / count),
        )

    performance = add_lift(performance)

    drop_columns = (
        list(actual_map.values())
        + list(baseline_map.values())
    )

    return performance.drop(*drop_columns)


def log_promotion_metric_changes(
    old_frame,
    new_frame,
    logger,
):
    """Compare every stored result field, retaining nulls and decimal amounts."""
    columns = sorted(old_frame.columns)

    def by_code(frame):
        rows = bounded_rows(frame.select(*columns), 74)
        result = {r["promo_code"]: r.asDict() for r in rows}
        if len(result) != len(rows) or None in result:
            raise ValueError("Duplicate or missing promotion codes")
        return result

    old_rows, new_rows = by_code(old_frame), by_code(new_frame)
    if set(old_rows) != set(new_rows):
        raise ValueError("Promotion codes changed during monthly reprocessing")

    changed = 0

    for promo_code in sorted(old_rows):
        changes = [c for c in columns if old_rows[promo_code][c] != new_rows[promo_code][c]]
        if changes:
            changed += 1
            logger.info("PROMOTION_METRICS promo_code=%s changed_fields=%s", promo_code, changes)

    logger.info(
        "PROMOTION_METRIC_CHANGE_SUMMARY promotions=%s changed=%s",
        len(old_rows),
        changed,
    )
    return len(new_rows), changed


# ---------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------

def main():
    args = parse_args()
    job04 = load_job04()

    with run_log(
        "05_reprocess_month",
        dataset=str(DATA_DIR),
        apply=args.apply, month=args.month, year=args.year,
    ) as logger, pipeline_access(
        logger.run_id, read_only=not (args.apply or args.prepare_manifest)
    ) as guard:
        if args.prepare_manifest and (args.apply or args.year is not None or args.month is not None):
            raise ValueError("Use --prepare-manifest on its own")
        require_history(DATA_DIR)
        spark = build_spark_session(
            "KloudKart-05A-Job05-Reprocess"
        )

        cached = []
        started = time.perf_counter()

        try:
            require_warehouse(spark)
            logger.info("SPARK_APP=%s VERSION=%s SHUFFLE=%s AQE=%s WAREHOUSE=%s",
                        spark.sparkContext.applicationId, spark.version,
                        spark.conf.get("spark.sql.shuffle.partitions"),
                        spark.conf.get("spark.sql.adaptive.enabled"),
                        spark.conf.get("spark.sql.catalog.lake.warehouse"))
            logger.info("DATASET_DIR=%s", DATA_DIR)

            if args.prepare_manifest:
                with job04.timed(
                    logger,
                    "prepare source-file manifest",
                ):
                    build_manifest(spark, job04, logger)

                logger.info("MANIFEST_READY")
                return

            if args.year is None or args.month is None:
                raise ValueError(
                    "Supply YEAR MONTH, or use --prepare-manifest."
                )

            month_key, month_start, month_end = (
                target_month_bounds(args.year, args.month)
            )

            logger.info(
                "TARGET_MONTH month=%s start=%s end_exclusive=%s",
                month_key,
                month_start,
                month_end,
            )

            require_tables(spark)
            snapshots_before = guard.watch(
                job04.TABLES.values(), lambda table: current_snapshot(spark, table)
            )

            for target in ("corrected_orders", "promotion_performance"):
                name = TABLES[target]
                require_current_rules(spark, name, snapshots_before[name])
            manifest, original_files = load_manifest()

            selected = select_manifest_files(
                manifest,
                month_start,
                month_end,
            )

            for source_name, paths in selected.items():
                logger.info(
                    "SELECTED_FILES source=%s files=%s",
                    source_name,
                    len(paths),
                )

            with job04.timed(
                logger,
                "read selected source files",
            ):
                sources = read_selected_sources(
                    spark,
                    selected,
                )

                sources["legacy_clickstream"] = filter_business_month(
                    sources["legacy_clickstream"],
                    "event_ts",
                    month_start,
                    month_end,
                )

                sources["platform_clickstream"] = filter_business_month(
                    sources["platform_clickstream"],
                    "event_ts",
                    month_start,
                    month_end,
                )

                sources["legacy_orders"] = filter_business_month(
                    sources["legacy_orders"],
                    "order_ts",
                    month_start,
                    month_end,
                )

                sources["platform_orders"] = filter_business_month(
                    sources["platform_orders"],
                    "order_ts",
                    month_start,
                    month_end,
                )

                products = job04.build_products(
                    sources["products"]
                )

                promotions = job04.build_promotions(
                    sources["promotions"]
                )

            # ---------------------------------------------------------
            # Clickstream
            # ---------------------------------------------------------

            with job04.timed(
                logger,
                "rebuild target-month clickstream",
            ):
                product_categories = products.select(
                    "product_id",
                    "category",
                )

                # Use Job04's exact normalisation functions. Only verify
                # resends when selected platform files include candidates.
                events_all = job04.union_frames([
                    job04.normalise_clickstream(
                        sources["legacy_clickstream"],
                        "legacy",
                        product_categories,
                    ),
                    job04.normalise_clickstream(
                        sources["platform_clickstream"],
                        "platform",
                        product_categories,
                    ),
                ])

                events_all = events_all.filter(
                    F.col("business_month") == month_key
                )

                job04.persist_and_count(
                    events_all,
                    "Target-month clickstream rows",
                    cached,
                    logger,
                    StorageLevel.DISK_ONLY,
                )

                resend_candidates = [
                    path
                    for path in selected["platform_clickstream"]
                    if "resend" in path.name.lower()
                ]

                if resend_candidates:
                    job04.verify_platform_resends(
                        events_all.where(F.col("source_system") == "platform"),
                        logger,
                    )
                else:
                    logger.info(
                        "RESEND_CHECK candidates=0 "
                        "verification=not_required"
                    )

                events_curated = (
                    events_all
                    .filter(F.col("outcome") == "accepted")
                    .select(*job04.CURATED_EVENT_COLUMNS)
                )

            # ---------------------------------------------------------
            # Orders and Finance
            # ---------------------------------------------------------

            with job04.timed(
                logger,
                "rebuild target-month orders and Finance",
            ):
                orders_all, order_history = (
                    job04.build_order_history(
                        sources,
                        products,
                        logger,
                        cached,
                    )
                )

                orders_all = orders_all.filter(
                    F.col("business_month") == month_key
                )

                order_history = order_history.filter(
                    F.col("order_month") == month_key
                )

                current_orders = job04.build_current_orders(
                    order_history,
                    logger,
                    cached=cached,
                )

                finance = job04.prepare_finance(
                    sources["finance_corrections"]
                )

                target_platform_keys = (
                    current_orders
                    .filter(F.col("source_system") == "platform")
                    .select("order_id", "line_no")
                    .distinct()
                )

                # Only instructions matching this month's current platform
                # lines are recalculated here. Existing UNASSIGNED Finance
                # audit rows remain in their separate Iceberg partition.
                finance_target = finance.join(
                    target_platform_keys,
                    ["order_id", "line_no"],
                    "left_semi",
                )

                corrected_orders, finance_audit = (
                    job04.apply_finance_corrections(
                        current_orders,
                        finance_target,
                    )
                )

                corrected_orders = corrected_orders.persist(
                    StorageLevel.MEMORY_AND_DISK
                )
                cached.append(corrected_orders)

                corrected_count = corrected_orders.count()

                logger.info(
                    "TARGET_MONTH_CURRENT_CORRECTED_LINES=%s",
                    f"{corrected_count:,}",
                )

                finance_audit = finance_audit.filter(
                    F.col("affected_order_month") == month_key
                )

                logger.info(
                    "FINANCE_AUDIT_MONTH_SCOPE month=%s "
                    "unassigned_partition=preserved",
                    month_key,
                )

            # ---------------------------------------------------------
            # Reconciliation and exceptions
            # ---------------------------------------------------------

            run_id = getattr(
                logger,
                "run_id",
                "unknown",
            )

            reconciliation = job04.build_reconciliation(
                events_all,
                orders_all,
                finance_audit,
                run_id,
            )

            reconciliation = reconciliation.filter(
                F.col("business_month") == month_key
            )

            exceptions = job04.build_exceptions(
                events_all,
                orders_all,
            )

            exceptions = exceptions.filter(
                F.col("business_month") == month_key
            )

            log_month_reconciliation(
                sources,
                reconciliation,
                finance_target,
                logger,
            )

            # ---------------------------------------------------------
            # Incremental promotion update
            # ---------------------------------------------------------

            old_events = (
                spark.table(TABLES["events"])
                .filter(F.col("event_month") == month_key)
            )

            old_orders = (
                spark.table(TABLES["corrected_orders"])
                .filter(F.col("order_month") == month_key)
            )

            old_performance = spark.table(
                TABLES["promotion_performance"]
            )

            performance = update_promotion_performance(
                spark, promotions, old_events, old_orders, events_curated,
                corrected_orders, month_start, month_end,
            )

            # ---------------------------------------------------------
            # Prepare and validate output schemas
            # ---------------------------------------------------------

            outputs = [
                (
                    events_curated,
                    TABLES["events"],
                    "event_month",
                ),
                (
                    order_history,
                    TABLES["order_history"],
                    "order_month",
                ),
                (
                    corrected_orders,
                    TABLES["corrected_orders"],
                    "order_month",
                ),
                (
                    finance_audit,
                    TABLES["finance_audit"],
                    "affected_order_month",
                ),
                (
                    reconciliation,
                    TABLES["reconciliation"],
                    "business_month",
                ),
                (
                    exceptions,
                    TABLES["exceptions"],
                    "business_month",
                ),
            ]

            aligned = []

            for frame, table, partition_column in outputs:
                frame = align_schema(
                    spark,
                    frame,
                    table,
                ).persist(StorageLevel.MEMORY_AND_DISK)

                cached.append(frame)

                count = count_in_month(frame, partition_column, month_key, table)
                required = (TABLES["events"], TABLES["order_history"],
                            TABLES["corrected_orders"], TABLES["reconciliation"])
                if table in required and count == 0:
                    raise ValueError(f"Refusing to empty {table} for {month_key}")

                logger.info(
                    "PREPARED table=%s month=%s rows=%s",
                    table,
                    month_key,
                    f"{count:,}",
                )

                aligned.append((
                    frame,
                    table,
                    partition_column,
                    count,
                ))

            performance = align_schema(
                spark,
                performance,
                TABLES["promotion_performance"],
            ).persist(StorageLevel.MEMORY_AND_DISK)

            cached.append(performance)

            # Cache before collecting metrics. Reuse the materialised rows for the write.
            with job04.timed(logger, "materialise and compare promotion performance"):
                performance_count, changed = log_promotion_metric_changes(
                    old_performance, performance, logger
                )
            if not performance_count or performance_count != promotions.count():
                raise ValueError("Promotion output count differs from the calendar or is empty")

            logger.info(
                "PREPARED table=%s rows=%s",
                TABLES["promotion_performance"],
                f"{performance_count:,}",
            )

            # ---------------------------------------------------------
            # Compare exact non-target file identities
            # ---------------------------------------------------------

            check_inventory(original_files, inventory(DATA_DIR))
            partitions_before = capture_unaffected_files(
                spark,
                month_key,
                logger,
            )

            # ---------------------------------------------------------
            # Dry run
            # ---------------------------------------------------------

            if not args.apply:
                partitions_after = (
                    capture_unaffected_files(
                        spark,
                        month_key,
                        logger,
                    )
                )

                guard.finish()
                verify_unaffected_files(
                    partitions_before,
                    partitions_after,
                )

                logger.info(
                    "DRY_RUN_COMPLETE month=%s "
                    "no Iceberg snapshots changed",
                    month_key,
                )

            # ---------------------------------------------------------
            # Apply
            # ---------------------------------------------------------

            else:
                logger.warning(
                    "Each Iceberg table commit is independent. "
                    "This is not a multi-table atomic transaction."
                )

                for frame, table, partition_column, count in aligned:
                    with job04.timed(
                        logger,
                        f"write {table}",
                    ):
                        write_frame(
                            guard, frame, table,
                            overwrite=F.col(partition_column) == F.lit(month_key),
                            allow_empty_noop=(count == 0),
                        )

                    verify_partition(
                        spark,
                        table,
                        partition_column,
                        month_key,
                        count,
                        logger,
                    )

                if changed:
                    with job04.timed(logger, "write global promotion performance"):
                        write_frame(guard, performance, TABLES["promotion_performance"],
                                    overwrite=F.lit(True))
                else:
                    logger.info("GLOBAL_PROMOTIONS_UNCHANGED write_skipped=true")

                actual_performance = (
                    spark.table(
                        TABLES["promotion_performance"]
                    ).count()
                )

                logger.info(
                    "READBACK table=%s expected=%s actual=%s",
                    TABLES["promotion_performance"],
                    performance_count,
                    actual_performance,
                )

                if actual_performance != performance_count:
                    raise ValueError(
                        "Promotion performance read-back count mismatch."
                    )

                partitions_after = (
                    capture_unaffected_files(
                        spark,
                        month_key,
                        logger,
                    )
                )

                verify_unaffected_files(
                    partitions_before,
                    partitions_after,
                )

                snapshots_after = guard.finish()

                changed_snapshots = [
                    name
                    for name in snapshots_before
                    if snapshots_before[name] != snapshots_after[name]
                ]

                logger.info(
                    "ICEBERG_SNAPSHOT_CHANGES tables=%s",
                    changed_snapshots,
                )

                logger.info(
                    "APPLY_COMPLETE month=%s "
                    "unaffected_partitions=unchanged",
                    month_key,
                )

            logger.info(
                "JOB_SECONDS=%.1f",
                time.perf_counter() - started,
            )

        except Exception as error:
            logger.exception(
                "JOB_ERROR=%s: %s",
                type(error).__name__,
                error,
            )
            raise

        finally:
            for frame in cached:
                try:
                    frame.unpersist(blocking=True)
                except Exception:
                    pass

            stop_spark_session(spark)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(
            f"JOB FAILED: {type(exc).__name__}: {exc}",
            file=sys.stderr,
        )
        sys.exit(1)