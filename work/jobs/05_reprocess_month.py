#!/usr/bin/env python3
"""Job 05: selectively reprocess one Kloud Kart business month.

Run once with --prepare-manifest to build file-level timestamp metadata.
Then run with YEAR MONTH to prepare a dry run, or add --apply to publish.

Job 04 remains the authority for source schemas and business transformations.
This job imports and reuses its functions; it does not change Job 04.
"""

import argparse
import importlib.util
import json
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from urllib.parse import unquote, urlparse

WORK_ROOT = Path(__file__).resolve().parents[1]
JOB04_PATH = Path(__file__).resolve().with_name("04_build_curated_tables.py")
MANIFEST_PATH = WORK_ROOT / "indexes" / "source_file_manifest.json"
sys.path.insert(0, str(WORK_ROOT))

from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.storagelevel import StorageLevel

from common.config import DATA_DIR
from common.run_logging import run_log
from common.spark_session import build_spark_session, stop_spark_session


CATALOG = "lake"
NAMESPACE = "curated"
HISTORY_START = "2024-10-01"
HISTORY_END = "2026-09-30"
HISTORY_END_EXCLUSIVE = "2026-10-01"

TABLES = {
    "events": f"{CATALOG}.{NAMESPACE}.fact_clickstream_event",
    "order_history": f"{CATALOG}.{NAMESPACE}.fact_order_line_original",
    "corrected_orders": f"{CATALOG}.{NAMESPACE}.fact_order_line_corrected",
    "finance_audit": f"{CATALOG}.{NAMESPACE}.finance_correction_audit",
    "reconciliation": f"{CATALOG}.{NAMESPACE}.source_reconciliation_counts",
    "exceptions": f"{CATALOG}.{NAMESPACE}.source_exceptions",
    "promotion_performance": f"{CATALOG}.{NAMESPACE}.fact_promotion_performance",
}

SOURCE_TIMESTAMP_COLUMNS = {
    "legacy_clickstream": "event_ts",
    "platform_clickstream": "event_ts",
    "legacy_orders": "order_ts",
    "platform_orders": "order_ts",
}


def load_job04():
    if not JOB04_PATH.is_file():
        raise FileNotFoundError(f"Job 04 was not found: {JOB04_PATH}")
    spec = importlib.util.spec_from_file_location("job04_curated_tables", JOB04_PATH)
    if spec is None or spec.loader is None:
        raise ImportError(f"Could not load Job 04: {JOB04_PATH}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def parse_args():
    parser = argparse.ArgumentParser(description="Reprocess one Kloud Kart business month.")
    parser.add_argument("year", nargs="?", type=int)
    parser.add_argument("month", nargs="?", type=int)
    parser.add_argument("--prepare-manifest", action="store_true")
    parser.add_argument("--apply", action="store_true")
    return parser.parse_args()


def target_month_bounds(year, month):
    if month < 1 or month > 12:
        raise ValueError("Month must be between 1 and 12.")
    first = date(year, month, 1)
    if month == 12:
        next_month = date(year + 1, 1, 1)
    else:
        next_month = date(year, month + 1, 1)
    month_key = first.strftime("%Y-%m")
    if first < date(2024, 10, 1) or first > date(2026, 9, 1):
        raise ValueError("Target month must be within 2024-10 to 2026-09.")
    return month_key, first.isoformat(), next_month.isoformat()


def source_path(value):
    """Convert Spark input_file_name URI to the mounted local path."""
    if value.startswith("file:"):
        return unquote(urlparse(value).path)
    return value


def build_manifest(spark, job04, logger):
    """Scan raw sources once and record per-file business timestamp ranges."""
    logger.info("MANIFEST_BUILD_START path=%s", MANIFEST_PATH)
    sources = job04.load_sources(spark)
    records = []

    for source_name, timestamp_column in SOURCE_TIMESTAMP_COLUMNS.items():
        frame = sources[source_name]
        job04.require_columns(frame, ["source_file", timestamp_column], source_name)
        grouped = (
            frame.groupBy("source_file")
            .agg(
                F.count(F.lit(1)).alias("row_count"),
                F.min(F.col(timestamp_column).cast("timestamp")).alias("min_ts"),
                F.max(F.col(timestamp_column).cast("timestamp")).alias("max_ts"),
            )
            .collect()
        )
        for row in grouped:
            if not row["source_file"]:
                continue
            records.append({
                "source_name": source_name,
                "source_file": row["source_file"],
                "local_path": source_path(row["source_file"]),
                "row_count": int(row["row_count"]),
                "min_ts": row["min_ts"].isoformat(sep=" ") if row["min_ts"] else None,
                "max_ts": row["max_ts"].isoformat(sep=" ") if row["max_ts"] else None,
            })
        logger.info("MANIFEST_SOURCE source=%s files=%s", source_name, len(grouped))

    if not records:
        raise ValueError("Manifest build found no source files.")

    MANIFEST_PATH.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "dataset_dir": str(DATA_DIR),
        "built_at_utc": datetime.utcnow().isoformat(timespec="seconds"),
        "files": records,
    }
    temporary = MANIFEST_PATH.with_suffix(".tmp")
    temporary.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    temporary.replace(MANIFEST_PATH)
    logger.info("MANIFEST_BUILD_COMPLETE files=%s", len(records))


def load_manifest():
    if not MANIFEST_PATH.is_file():
        raise FileNotFoundError(
            f"Source manifest is missing: {MANIFEST_PATH}. "
            "Run Job 05 with --prepare-manifest first."
        )
    payload = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    if payload.get("dataset_dir") != str(DATA_DIR):
        raise ValueError("Manifest DATA_DIR does not match the current dataset.")
    return payload["files"]


def select_manifest_files(manifest, month_start, month_end_exclusive):
    """Use timestamp ranges, not ingestion folder names, to select files."""
    start_dt = datetime.fromisoformat(month_start)
    end_dt = datetime.fromisoformat(month_end_exclusive)
    selected = {name: [] for name in SOURCE_TIMESTAMP_COLUMNS}
    for item in manifest:
        if item["source_name"] not in selected or not item["min_ts"] or not item["max_ts"]:
            continue
        minimum = datetime.fromisoformat(item["min_ts"])
        maximum = datetime.fromisoformat(item["max_ts"])
        if minimum < end_dt and maximum >= start_dt:
            selected[item["source_name"]].append(Path(item["local_path"]))
    for name in selected:
        selected[name] = sorted(set(selected[name]))
    return selected


def read_selected_sources(spark, selected, manifest):
    """Reuse source_readers' explicit schemas and contract checks.

    Its file-discovery function is temporarily redirected to the manifest's
    selected files. The original function is restored immediately afterwards.
    """
    import common.source_readers as readers
    import common.config as config
    import common.schemas as schemas

    original_find = readers.find_parquet_files
    original_clickstream = readers.read_clickstream

    pattern_to_source = {
        str(config.CLICKSTREAM_LEGACY_FILES): "legacy_clickstream",
        str(config.CLICKSTREAM_PLATFORM_FILES): "platform_clickstream",
        str(config.ORDER_FILES): "orders",
    }
    # Some months pre-date a source system. The contract reader groups both
    # order schemas in one call, so include that source's full file set when
    # it has no target-month files; the business timestamp filter below then
    # removes rows outside the requested month. This fallback is for orders
    # only, not clickstream.
    all_legacy_orders = [Path(x["local_path"]) for x in manifest if x["source_name"] == "legacy_orders"]
    all_platform_orders = [Path(x["local_path"]) for x in manifest if x["source_name"] == "platform_orders"]
    order_legacy = selected["legacy_orders"] or all_legacy_orders
    order_platform = selected["platform_orders"] or all_platform_orders
    selected_orders = sorted(set(order_legacy + order_platform))

    def find_selected(folder, pattern):
        key = pattern_to_source.get(str(pattern))
        if key == "legacy_clickstream":
            return selected["legacy_clickstream"]
        if key == "platform_clickstream":
            return selected["platform_clickstream"]
        if key == "orders":
            return selected_orders
        return original_find(folder, pattern)

    def clickstream_selected(session, source_type, data_root=DATA_DIR):
        source_name = f"{source_type}_clickstream"
        if selected[source_name]:
            return original_clickstream(session, source_type, data_root)
        schema = (
            schemas.LEGACY_CLICKSTREAM_SCHEMA
            if source_type == "legacy"
            else schemas.PLATFORM_CLICKSTREAM_SCHEMA
        )
        return session.createDataFrame([], schema).withColumn(
            "source_file", F.lit(None).cast("string")
        )

    readers.find_parquet_files = find_selected
    readers.read_clickstream = clickstream_selected
    try:
        # read_all_sources calls these module-level functions, so its normal
        # schema, export-contract and reference-data handling is retained.
        return readers.read_all_sources(spark)
    finally:
        readers.find_parquet_files = original_find
        readers.read_clickstream = original_clickstream


def filter_business_month(frame, timestamp_column, start, end_exclusive):
    timestamp = F.col(timestamp_column).cast("timestamp")
    return frame.filter(
        (timestamp >= F.lit(start).cast("timestamp"))
        & (timestamp < F.lit(end_exclusive).cast("timestamp"))
    )


def require_tables(spark):
    missing = [name for name in TABLES.values() if not spark.catalog.tableExists(name)]
    if missing:
        raise ValueError("Run and validate Job 04 first. Missing: " + ", ".join(missing))


def align_schema(spark, frame, table):
    expected = spark.table(table).columns
    actual = frame.columns
    if set(expected) != set(actual):
        raise ValueError(
            f"Schema mismatch for {table}; missing={sorted(set(expected)-set(actual))}; "
            f"unexpected={sorted(set(actual)-set(expected))}"
        )
    return frame.select(*expected)


def add_window_dates(windows):
    return windows.withColumn(
        "join_date",
        F.explode(F.sequence(
            F.to_date("window_start"),
            F.to_date(F.expr("window_end - INTERVAL 1 SECOND")),
        )),
    )


def metrics_for_windows(events, orders, windows, group_columns):
    """Calculate Job04's five metrics for the supplied promotion windows."""
    keys = [F.col(f"w.{name}").alias(name) for name in group_columns]
    joined_windows = add_window_dates(windows)

    event_metrics = (
        events.filter(F.col("event_type").isin("page_view", "cart_add", "purchase"))
        .alias("e")
        .join(
            F.broadcast(joined_windows).alias("w"),
            (F.col("e.event_date") == F.col("w.join_date"))
            & (F.col("e.event_ts") >= F.col("w.window_start"))
            & (F.col("e.event_ts") < F.col("w.window_end"))
            & ((F.col("w.category") == "ALL") | (F.col("e.category") == F.col("w.category"))),
            "inner",
        )
        .groupBy(*keys)
        .agg(
            F.sum(F.when(F.col("e.event_type") == "page_view", 1).otherwise(0)).alias("views"),
            F.sum(F.when(F.col("e.event_type") == "cart_add", 1).otherwise(0)).alias("cart_adds"),
            F.sum(F.when(F.col("e.event_type") == "purchase", 1).otherwise(0)).alias("purchases"),
        )
    )

    order_metrics = (
        orders.filter(F.col("status") != "cancelled")
        .alias("o")
        .join(
            F.broadcast(joined_windows).alias("w"),
            (F.col("o.order_date") == F.col("w.join_date"))
            & (F.col("o.order_ts") >= F.col("w.window_start"))
            & (F.col("o.order_ts") < F.col("w.window_end"))
            & ((F.col("w.category") == "ALL") | (F.col("o.category") == F.col("w.category"))),
            "inner",
        )
        .groupBy(*keys)
        .agg(
            F.countDistinct("o.order_id").alias("orders"),
            F.sum("o.net_revenue_ghs").alias("net_revenue_ghs"),
        )
    )

    base = windows.select(*group_columns).distinct()
    return (
        base.join(event_metrics, group_columns, "left")
        .join(order_metrics, group_columns, "left")
        .fillna(0, subset=["views", "cart_adds", "purchases", "orders", "net_revenue_ghs"])
    )


def metric_delta(old_frame, new_frame, windows, group_columns):
    metric_columns = ["views", "cart_adds", "purchases", "orders", "net_revenue_ghs"]
    old_metrics = metrics_for_windows(old_frame[0], old_frame[1], windows, group_columns).alias("o")
    new_metrics = metrics_for_windows(new_frame[0], new_frame[1], windows, group_columns).alias("n")
    condition = None
    for key in group_columns:
        part = F.col(f"n.{key}") == F.col(f"o.{key}")
        condition = part if condition is None else condition & part
    joined = new_metrics.join(old_metrics, condition, "full")
    selected = [
        F.coalesce(F.col(f"n.{key}"), F.col(f"o.{key}")).alias(key)
        for key in group_columns
    ]
    for metric in metric_columns:
        selected.append(
            (F.coalesce(F.col(f"n.{metric}"), F.lit(0))
             - F.coalesce(F.col(f"o.{metric}"), F.lit(0))).alias(metric)
        )
    return joined.select(*selected)


def update_promotion_performance(spark, job04, promotions, old_events, old_orders, new_events, new_orders, target_start, target_end):
    """Apply target-month metric deltas to the existing global promotion result.

    Candidate-window count and definitions remain unchanged. Only the old
    versus new contribution from this business month is added to the stored
    actual totals and baseline totals.
    """
    month_start = F.lit(target_start).cast("timestamp")
    month_end = F.lit(target_end).cast("timestamp")
    actual_windows = (
        promotions.select(
            "promo_code", "category",
            F.col("starts_at_local").alias("window_start"),
            F.col("ends_at_local").alias("window_end"),
        )
        .filter((F.col("window_start") < month_end) & (F.col("window_end") > month_start))
    )

    last_second = F.expr("ends_at_local - INTERVAL 1 SECOND")
    active_dates = promotions.select(
        F.explode(F.sequence(F.to_date("starts_at_local"), F.to_date(last_second))).alias("active_date")
    ).distinct()
    calendar = spark.range(1).select(
        F.explode(F.sequence(F.to_date(F.lit(HISTORY_START)), F.to_date(F.lit(HISTORY_END)))).alias("candidate_date")
    )
    templates = promotions.select(
        "promo_code", "category",
        F.dayofweek("starts_at_local").alias("_weekday"),
        (F.col("starts_at_local") - F.date_trunc("day", "starts_at_local")).alias("_offset"),
        (F.col("ends_at_local") - F.col("starts_at_local")).alias("_duration"),
    )
    candidates = (
        templates.join(calendar, F.col("_weekday") == F.dayofweek("candidate_date"))
        .join(F.broadcast(active_dates), F.col("candidate_date") == F.col("active_date"), "left_anti")
        .withColumn("window_start", F.col("candidate_date").cast("timestamp") + F.col("_offset"))
        .withColumn("window_end", F.col("window_start") + F.col("_duration"))
        .filter(F.col("window_end") <= F.lit(HISTORY_END_EXCLUSIVE).cast("timestamp"))
        .filter((F.col("window_start") < month_end) & (F.col("window_end") > month_start))
        .select("promo_code", "category", "window_start", "window_end", "candidate_date")
    )

    old_pair = (old_events, old_orders)
    new_pair = (new_events, new_orders)
    actual_delta = metric_delta(old_pair, new_pair, actual_windows, ["promo_code"])
    baseline_window_delta = metric_delta(old_pair, new_pair, candidates, ["promo_code", "candidate_date"])
    baseline_delta = baseline_window_delta.groupBy("promo_code").agg(
        *[F.sum(name).alias(name) for name in ["views", "cart_adds", "purchases", "orders", "net_revenue_ghs"]]
    )

    performance = spark.table(TABLES["promotion_performance"])
    performance = performance.join(actual_delta.withColumnRenamed("views", "_d_promotion_views")
        .withColumnRenamed("cart_adds", "_d_promotion_cart_adds")
        .withColumnRenamed("purchases", "_d_promotion_purchases")
        .withColumnRenamed("orders", "_d_promotion_orders")
        .withColumnRenamed("net_revenue_ghs", "_d_promotion_revenue"), "promo_code", "left")
    performance = performance.join(baseline_delta.withColumnRenamed("views", "_d_base_views")
        .withColumnRenamed("cart_adds", "_d_base_cart_adds")
        .withColumnRenamed("purchases", "_d_base_purchases")
        .withColumnRenamed("orders", "_d_base_orders")
        .withColumnRenamed("net_revenue_ghs", "_d_base_revenue"), "promo_code", "left")

    actual_map = {
        "promotion_views": "_d_promotion_views",
        "promotion_cart_adds": "_d_promotion_cart_adds",
        "promotion_purchases": "_d_promotion_purchases",
        "promotion_orders": "_d_promotion_orders",
        "promotion_net_revenue_ghs": "_d_promotion_revenue",
    }
    for column, delta in actual_map.items():
        performance = performance.withColumn(
            column, F.col(column) + F.coalesce(F.col(delta), F.lit(0))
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
        total = F.coalesce(F.col(column), F.lit(0)) * count + F.coalesce(F.col(delta), F.lit(0))
        performance = performance.withColumn(
            column,
            F.when(count > 0, total / count).otherwise(F.lit(None).cast("double")),
        )

    performance = performance.withColumn(
        "promotion_view_to_buy",
        F.when(F.col("promotion_views") > 0, F.round(F.col("promotion_purchases") / F.col("promotion_views"), 4)),
    )
    for metric, actual, baseline in [
        ("views", "promotion_views", "baseline_views_per_window"),
        ("cart_adds", "promotion_cart_adds", "baseline_cart_adds_per_window"),
        ("purchases", "promotion_purchases", "baseline_purchases_per_window"),
        ("orders", "promotion_orders", "baseline_orders_per_window"),
        ("net_revenue", "promotion_net_revenue_ghs", "baseline_net_revenue_per_window"),
    ]:
        has_baseline = F.col("comparable_window_count") > 0
        performance = performance.withColumn(
            f"{metric}_difference",
            F.when(has_baseline, F.col(actual) - F.col(baseline)),
        ).withColumn(
            f"{metric}_lift_pct",
            F.when(
                has_baseline & (F.col(baseline) != 0),
                F.round((F.col(actual) - F.col(baseline)) / F.col(baseline) * 100, 1),
            ),
        )
    drop_columns = list(actual_map.values()) + list(baseline_map.values())
    return performance.drop(*drop_columns)


def write_partition(frame, table, partition_column, month):
    frame.writeTo(table).overwrite(F.col(partition_column) == F.lit(month))


def verify_partition(spark, table, partition_column, month, expected, logger):
    actual = spark.table(table).filter(F.col(partition_column) == month).count()
    logger.info("READBACK table=%s month=%s expected=%s actual=%s", table, month, expected, actual)
    if actual != expected:
        raise ValueError(f"Read-back mismatch for {table}: expected {expected}, got {actual}.")


def main():
    args = parse_args()
    job04 = load_job04()
    with run_log("05_reprocess_month", dataset=str(DATA_DIR)) as logger:
        spark = build_spark_session("KloudKart-05A-Job05-Reprocess")
        cached = []
        started = time.perf_counter()
        try:
            if args.prepare_manifest:
                with job04.timed(logger, "prepare source-file manifest"):
                    build_manifest(spark, job04, logger)
                logger.info("STATUS=MANIFEST_READY")
                return

            if args.year is None or args.month is None:
                raise ValueError("Supply YEAR MONTH, or use --prepare-manifest.")
            month_key, month_start, month_end = target_month_bounds(args.year, args.month)
            require_tables(spark)
            job04.evolve_finance_audit_schema(spark)
            manifest = load_manifest()
            selected = select_manifest_files(manifest, month_start, month_end)
            for source_name, paths in selected.items():
                logger.info("SELECTED_FILES source=%s files=%s", source_name, len(paths))

            with job04.timed(logger, "read selected source files"):
                sources = read_selected_sources(spark, selected, manifest)
                sources["legacy_clickstream"] = filter_business_month(sources["legacy_clickstream"], "event_ts", month_start, month_end)
                sources["platform_clickstream"] = filter_business_month(sources["platform_clickstream"], "event_ts", month_start, month_end)
                sources["legacy_orders"] = filter_business_month(sources["legacy_orders"], "order_ts", month_start, month_end)
                sources["platform_orders"] = filter_business_month(sources["platform_orders"], "order_ts", month_start, month_end)
                products = job04.build_products(sources["products"])
                promotions = job04.build_promotions(sources["promotions"])

            with job04.timed(logger, "rebuild target-month clickstream"):
                events_all, events_curated = job04.build_events(sources, products, logger, cached)
                events_curated = events_curated.filter(F.col("event_month") == month_key)
                events_all = events_all.filter(F.col("business_month") == month_key)

            with job04.timed(logger, "rebuild target-month orders and Finance"):
                orders_all, order_history = job04.build_order_history(sources, products, logger, cached)
                orders_all = orders_all.filter(F.col("business_month") == month_key)
                order_history = order_history.filter(F.col("order_month") == month_key)
                current_orders = job04.build_current_orders(order_history, logger)
                finance = job04.prepare_finance(sources["finance_corrections"])
                target_platform_keys = current_orders.filter(F.col("source_system") == "platform").select("order_id", "line_no").distinct()
                finance_target = finance.join(target_platform_keys, ["order_id", "line_no"], "left_semi")
                corrected_orders, finance_audit = job04.apply_finance_corrections(current_orders, finance_target)
                corrected_orders = corrected_orders.persist(StorageLevel.MEMORY_AND_DISK)
                cached.append(corrected_orders)
                corrected_count = corrected_orders.count()
                logger.info("TARGET_MONTH_CURRENT_CORRECTED_LINES=%s", corrected_count)

            run_id = getattr(logger, "run_id", "unknown")
            reconciliation = job04.build_reconciliation(events_all, orders_all, finance_audit, run_id)
            exceptions = job04.build_exceptions(events_all, orders_all)
            reconciliation = reconciliation.filter(F.col("business_month") == month_key)
            exceptions = exceptions.filter(F.col("business_month") == month_key)
            finance_audit = finance_audit.filter(F.col("affected_order_month") == month_key)

            old_events = spark.table(TABLES["events"]).filter(F.col("event_month") == month_key)
            old_orders = spark.table(TABLES["corrected_orders"]).filter(F.col("order_month") == month_key)
            with job04.timed(logger, "incrementally update promotion performance"):
                performance = update_promotion_performance(
                    spark, job04, promotions, old_events, old_orders,
                    events_curated, corrected_orders, month_start, month_end,
                )

            outputs = [
                (events_curated, TABLES["events"], "event_month"),
                (order_history, TABLES["order_history"], "order_month"),
                (corrected_orders, TABLES["corrected_orders"], "order_month"),
                (finance_audit, TABLES["finance_audit"], "affected_order_month"),
                (reconciliation, TABLES["reconciliation"], "business_month"),
                (exceptions, TABLES["exceptions"], "business_month"),
            ]
            aligned = []
            for frame, table, partition_column in outputs:
                frame = align_schema(spark, frame, table).persist(StorageLevel.MEMORY_AND_DISK)
                cached.append(frame)
                count = frame.count()
                logger.info("PREPARED table=%s month=%s rows=%s", table, month_key, count)
                aligned.append((frame, table, partition_column, count))
            performance = align_schema(spark, performance, TABLES["promotion_performance"]).persist(StorageLevel.MEMORY_AND_DISK)
            cached.append(performance)
            performance_count = performance.count()

            if not args.apply:
                logger.info("DRY_RUN_COMPLETE no Iceberg tables modified")
            else:
                logger.warning("Each Iceberg table commit is independent; this is not a multi-table atomic transaction.")
                for frame, table, partition_column, count in aligned:
                    with job04.timed(logger, f"write {table}"):
                        write_partition(frame, table, partition_column, month_key)
                    verify_partition(spark, table, partition_column, month_key, count, logger)
                with job04.timed(logger, "write global promotion performance"):
                    performance.writeTo(TABLES["promotion_performance"]).overwrite(F.lit(True))
                actual_performance = spark.table(TABLES["promotion_performance"]).count()
                logger.info("READBACK table=%s expected=%s actual=%s", TABLES["promotion_performance"], performance_count, actual_performance)
                if actual_performance != performance_count:
                    raise ValueError("Promotion performance read-back count mismatch.")
                logger.info("STATUS=SUCCESS")

            logger.info("JOB_SECONDS=%.1f", time.perf_counter() - started)
        except Exception as error:
            logger.exception("STATUS=FAILED ERROR=%s: %s", type(error).__name__, error)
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
        print(f"JOB FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        sys.exit(1)
