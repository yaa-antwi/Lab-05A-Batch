#!/usr/bin/env python3
"""Recompute promotion metrics and compare them. Use --publish to replace the result.

Inputs:
    lake.curated.dim_promotion
    lake.curated.fact_clickstream_event
    lake.curated.fact_order_line_corrected

Optional outputs with --publish:
    lake.curated.fact_promotion_performance
    lake.curated.promotion_performance_run_metadata

The job does not read or modify raw source files.
"""

import argparse
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

WORK_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORK_ROOT))

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.storagelevel import StorageLevel

from common.promotion_rules import (
    HISTORY_START, HISTORY_END_EXCLUSIVE, add_lift, business_time, promotion_windows,
)
from common.run_logging import run_log
from common.write_guard import pipeline_access
from common.iceberg_checks import current_snapshot, require_warehouse, require_current_rules, write_frame
from common.spark_session import (
    build_spark_session,
    stop_spark_session,
)


# ---------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------

PROMOTIONS_TABLE = "lake.curated.dim_promotion"
EVENTS_TABLE = "lake.curated.fact_clickstream_event"
ORDERS_TABLE = "lake.curated.fact_order_line_corrected"

OUTPUT_TABLE = "lake.curated.fact_promotion_performance"
METADATA_TABLE = (
    "lake.curated.promotion_performance_run_metadata"
)


EVENT_TYPES = ["page_view", "cart_add", "purchase"]

OUTPUT_COLUMNS = [
    "promo_code",
    "category",
    "starts_at_local",
    "ends_at_local",
    "promotion_views",
    "promotion_cart_adds",
    "promotion_purchases",
    "promotion_orders",
    "promotion_net_revenue_ghs",
    "comparable_window_count",
    "baseline_views_per_window",
    "baseline_cart_adds_per_window",
    "baseline_purchases_per_window",
    "baseline_orders_per_window",
    "baseline_net_revenue_per_window",
    "promotion_view_to_buy",
    "views_difference",
    "views_lift_pct",
    "cart_adds_difference",
    "cart_adds_lift_pct",
    "purchases_difference",
    "purchases_lift_pct",
    "orders_difference",
    "orders_lift_pct",
    "net_revenue_difference",
    "net_revenue_lift_pct",
]


# ---------------------------------------------------------------------
# General validation and table helpers
# ---------------------------------------------------------------------

def require_columns(dataframe, required, label):
    missing = sorted(set(required) - set(dataframe.columns))

    if missing:
        raise ValueError(
            f"{label} is missing required columns: {missing}"
        )


def require_existing_tables(spark):
    required_tables = [
        PROMOTIONS_TABLE,
        EVENTS_TABLE,
        ORDERS_TABLE,
        OUTPUT_TABLE,
    ]

    missing = [
        table
        for table in required_tables
        if not spark.catalog.tableExists(table)
    ]

    if missing:
        raise ValueError(
            "Required curated Iceberg tables do not exist: "
            + ", ".join(missing)
        )


def validate_unique(dataframe, keys, label):
    duplicate = (
        dataframe
        .groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )

    if duplicate:
        raise ValueError(
            f"{label} contains duplicate keys: {keys}"
        )


def align_to_existing_table(dataframe, table, expected_columns):
    """Preserve the existing Iceberg table's column order and data types."""

    spark = dataframe.sparkSession
    target_schema = spark.table(table).schema

    target_columns = [field.name for field in target_schema]

    if target_columns != expected_columns:
        raise ValueError(
            f"{table} schema does not match the expected output contract.\n"
            f"Expected: {expected_columns}\n"
            f"Found:    {target_columns}"
        )

    source_columns = dataframe.columns

    if set(source_columns) != set(target_columns):
        raise ValueError(
            f"{table} output columns do not match the target schema.\n"
            f"Output: {source_columns}\n"
            f"Target: {target_columns}"
        )

    return dataframe.select(
        *[
            F.col(field.name)
            .cast(field.dataType)
            .alias(field.name)
            for field in target_schema
        ]
    )


def validate_promotion_calendar(promotions):
    required = [
        "promo_code",
        "category",
        "starts_at_local",
        "ends_at_local",
    ]

    require_columns(
        promotions,
        required,
        "Promotion calendar",
    )

    validate_unique(
        promotions,
        ["promo_code"],
        "Promotion calendar",
    )

    invalid = promotions.filter(
        F.col("promo_code").isNull()
        | (F.trim("promo_code") == "")
        | F.col("category").isNull()
        | F.col("starts_at_local").isNull()
        | F.col("ends_at_local").isNull()
        | (
            F.col("ends_at_local")
            <= F.col("starts_at_local")
        )
        | (
            F.col("starts_at_local")
            < F.lit(HISTORY_START).cast("timestamp")
        )
        | (
            F.col("ends_at_local")
            >= F.lit(HISTORY_END_EXCLUSIVE).cast("timestamp")
        )
        | (
            F.col("starts_at_local")
            >= F.lit(HISTORY_END_EXCLUSIVE).cast("timestamp")
        )
    )

    if invalid.limit(1).count():
        raise ValueError(
            "Promotion calendar contains invalid codes or windows, "
            "or a window outside the defined history."
        )


# ---------------------------------------------------------------------
# Window aggregation
# ---------------------------------------------------------------------

def add_join_dates(windows):
    """Expand each time window into the dates it touches."""

    last_included_timestamp = F.expr(
        "window_end - INTERVAL 1 SECOND"
    )

    return windows.withColumn(
        "join_date",
        F.explode(
            F.sequence(
                F.to_date("window_start"),
                F.to_date(last_included_timestamp),
            )
        ),
    )


def metrics_for_windows(events, orders, windows):
    """Calculate event and order metrics without joining events to orders."""

    windows_with_dates = add_join_dates(windows)

    event_metrics = (
        events
        .filter(F.col("event_type").isin(EVENT_TYPES))
        .alias("e")
        .join(
            F.broadcast(windows_with_dates).alias("w"),
            (
                F.col("e.event_date")
                == F.col("w.join_date")
            )
            & (
                F.col("e.event_ts")
                >= F.col("w.window_start")
            )
            & (
                F.col("e.event_ts")
                < F.col("w.window_end")
            )
            & (
                (F.col("w.category") == "ALL")
                | (F.col("e.category") == F.col("w.category"))
            ),
            "inner",
        )
        .groupBy(
            F.col("w.promo_code").alias("promo_code"),
            F.col("w.window_start").alias("window_start"),
            F.col("w.window_end").alias("window_end"),
        )
        .agg(
            F.sum(
                F.when(F.col("e.event_type") == "page_view", 1)
                .otherwise(0)
            ).cast("long").alias("views"),
            F.sum(
                F.when(F.col("e.event_type") == "cart_add", 1)
                .otherwise(0)
            ).cast("long").alias("cart_adds"),
            F.sum(
                F.when(F.col("e.event_type") == "purchase", 1)
                .otherwise(0)
            ).cast("long").alias("purchases"),
        )
    )

    order_metrics = (
        orders
        .filter(
            F.lower(F.trim(F.col("status"))) != "cancelled"
        )
        .alias("o")
        .join(
            F.broadcast(windows_with_dates).alias("w"),
            (
                F.col("o.order_date")
                == F.col("w.join_date")
            )
            & (
                F.col("o.order_ts")
                >= F.col("w.window_start")
            )
            & (
                F.col("o.order_ts")
                < F.col("w.window_end")
            )
            & (
                (F.col("w.category") == "ALL")
                | (F.col("o.category") == F.col("w.category"))
            ),
            "inner",
        )
        .groupBy(
            F.col("w.promo_code").alias("promo_code"),
            F.col("w.window_start").alias("window_start"),
            F.col("w.window_end").alias("window_end"),
        )
        .agg(
            F.countDistinct("o.order_id")
            .cast("long")
            .alias("orders"),
            F.sum("o.net_revenue_ghs")
            .alias("net_revenue_ghs"),
        )
    )

    # Start from the complete window list so windows with no activity
    # remain present and correctly contribute zero to the baseline.
    base = windows.select(
        "promo_code",
        "window_start",
        "window_end",
    )

    return (
        base
        .join(
            event_metrics,
            [
                "promo_code",
                "window_start",
                "window_end",
            ],
            "left",
        )
        .join(
            order_metrics,
            [
                "promo_code",
                "window_start",
                "window_end",
            ],
            "left",
        )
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


# ---------------------------------------------------------------------
# Build the 26-column promotion performance result
# ---------------------------------------------------------------------

def build_promotion_performance(
    spark,
    promotions,
    events,
    orders,
    logger,
    cached=None,
):
    actual_windows, candidate_windows = promotion_windows(spark, promotions)

    if cached is not None:
        cached.append(candidate_windows.cache())

    candidate_counts = (
        candidate_windows
        .groupBy("promo_code")
        .agg(
            F.count(F.lit(1))
            .cast("long")
            .alias("comparable_window_count")
        )
    )

    logger.info(
        "COMPARABLE_WINDOWS=%s",
        f"{candidate_windows.count():,}",
    )

    actual_metrics = metrics_for_windows(
        events,
        orders,
        actual_windows,
    ).alias("a")

    baseline_metrics = metrics_for_windows(
        events,
        orders,
        candidate_windows,
    )

    baseline = (
        baseline_metrics
        .groupBy("promo_code")
        .agg(
            F.avg("views").alias("baseline_views_per_window"),
            F.avg("cart_adds").alias(
                "baseline_cart_adds_per_window"
            ),
            F.avg("purchases").alias(
                "baseline_purchases_per_window"
            ),
            F.avg("orders").alias(
                "baseline_orders_per_window"
            ),
            F.avg("net_revenue_ghs").alias(
                "baseline_net_revenue_per_window"
            ),
        )
    )

    actual = (
        actual_metrics
        .select(
            "promo_code",
            F.col("views").alias("promotion_views"),
            F.col("cart_adds").alias("promotion_cart_adds"),
            F.col("purchases").alias("promotion_purchases"),
            F.col("orders").alias("promotion_orders"),
            F.col("net_revenue_ghs").alias(
                "promotion_net_revenue_ghs"
            ),
        )
    )

    result = (
        promotions
        .select(
            "promo_code",
            "category",
            "starts_at_local",
            "ends_at_local",
        )
        .join(actual, "promo_code", "left")
        .join(candidate_counts, "promo_code", "left")
        .join(baseline, "promo_code", "left")
        .fillna(
            0,
            subset=[
                "promotion_views",
                "promotion_cart_adds",
                "promotion_purchases",
                "promotion_orders",
                "promotion_net_revenue_ghs",
                "comparable_window_count",
            ],
        )
    )

    return add_lift(result).select(*OUTPUT_COLUMNS)


# ---------------------------------------------------------------------
# Output validation and metadata
# ---------------------------------------------------------------------

def validate_output(result, promotions, promotion_count=None):
    if result.columns != OUTPUT_COLUMNS:
        raise ValueError(
            "Promotion performance output columns do not match "
            "the 26-column contract."
        )

    result_count = result.count()
    if promotion_count is None:
        promotion_count = promotions.count()

    if result_count != promotion_count:
        raise ValueError(
            f"Expected one output row per promotion: "
            f"promotions={promotion_count}, output={result_count}"
        )

    validate_unique(
        result,
        ["promo_code"],
        "Promotion performance output",
    )

    invalid_counts = result.filter(
        (F.col("promotion_views") < 0)
        | (F.col("promotion_cart_adds") < 0)
        | (F.col("promotion_purchases") < 0)
        | (F.col("promotion_orders") < 0)
        | (F.col("comparable_window_count") < 0)
    )

    if invalid_counts.limit(1).count():
        raise ValueError(
            "Promotion performance contains negative metric counts."
        )

    return result_count


def write_metadata(
    guard,
    spark,
    run_id,
    started_at,
    finished_at,
    runtime_seconds,
    promotion_count,
    event_rows,
    order_rows,
):
    metadata_schema = StructType([
        StructField("run_id", StringType(), False),
        StructField("started_at", TimestampType(), False),
        StructField("finished_at", TimestampType(), False),
        StructField("runtime_seconds", DoubleType(), False),
        StructField("promotion_count", LongType(), False),
        StructField("event_rows", LongType(), False),
        StructField("order_rows", LongType(), False),
        StructField("status", StringType(), False),
    ])

    metadata = spark.createDataFrame(
        [(
            run_id,
            started_at,
            finished_at,
            float(runtime_seconds),
            int(promotion_count),
            int(event_rows),
            int(order_rows),
            "SUCCESS",
        )],
        schema=metadata_schema,
    )

    if spark.catalog.tableExists(METADATA_TABLE):
        target_schema = spark.table(METADATA_TABLE).schema
        target_columns = [field.name for field in target_schema]

        if set(target_columns) != set(metadata.columns):
            raise ValueError(
                "Existing metadata table has a different schema. "
                f"Existing: {target_columns}; "
                f"new metadata: {metadata.columns}"
            )

        metadata = metadata.select(
            *[
                F.col(field.name)
                .cast(field.dataType)
                .alias(field.name)
                for field in target_schema
            ]
        )

    write_frame(guard, metadata, METADATA_TABLE, append=True, create=True)


# ---------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Independently recompute the promotion table")
    parser.add_argument("--publish", action="store_true", help="Replace the report after recomputing")
    args = parser.parse_args()
    with run_log("06_build_promotion_performance", publish=args.publish) as logger, pipeline_access(
        logger.run_id, read_only=not args.publish
    ) as guard:
        spark = build_spark_session(
            "KloudKart-05A-PromotionPerformance"
        )

        cached = []
        started_clock = time.perf_counter()
        started_at = datetime.now(timezone.utc).replace(
            tzinfo=None
        )

        run_id = getattr(
            logger,
            "run_id",
            f"promotion-performance-{int(time.time())}",
        )

        try:
            require_warehouse(spark)
            logger.info("SPARK_APP=%s VERSION=%s SHUFFLE=%s AQE=%s WAREHOUSE=%s",
                        spark.sparkContext.applicationId, spark.version,
                        spark.conf.get("spark.sql.shuffle.partitions"),
                        spark.conf.get("spark.sql.adaptive.enabled"),
                        spark.conf.get("spark.sql.catalog.lake.warehouse"))
            logger.info("JOB=06_build_promotion_performance")
            logger.info("RUN_ID=%s", run_id)

            require_existing_tables(spark)
            heads = guard.watch(
                [PROMOTIONS_TABLE, EVENTS_TABLE, ORDERS_TABLE, OUTPUT_TABLE, METADATA_TABLE],
                lambda table: current_snapshot(spark, table),
            )

            # ---------------------------------------------------------
            # 1. Read curated inputs
            # ---------------------------------------------------------

            require_current_rules(spark, ORDERS_TABLE, heads[ORDERS_TABLE])
            promotions = spark.table(PROMOTIONS_TABLE)
            events = spark.table(EVENTS_TABLE)
            orders = spark.table(ORDERS_TABLE).withColumn("order_ts", business_time())

            require_columns(
                events,
                [
                    "event_id",
                    "event_type",
                    "event_ts",
                    "event_date",
                    "category",
                ],
                "Curated clickstream",
            )

            require_columns(
                orders,
                [
                    "order_id",
                    "order_ts",
                    "order_date",
                    "status",
                    "net_revenue_ghs",
                    "category",
                ],
                "Finance-corrected order lines",
            )

            validate_promotion_calendar(promotions)

            events = events.select(
                "event_id",
                "event_type",
                "event_ts",
                "event_date",
                "category",
            )

            orders = orders.select(
                "order_id",
                "order_ts",
                "order_date",
                "status",
                "net_revenue_ghs",
                "category",
            )

            # The curated clickstream table already contains accepted
            # distinct events only. Do not apply a raw resend filter here.

            events = events.persist(
                StorageLevel.MEMORY_AND_DISK
            )
            cached.append(events)

            orders = orders.persist(
                StorageLevel.MEMORY_AND_DISK
            )
            cached.append(orders)

            event_rows = events.count()
            order_rows = orders.count()
            promotion_rows = promotions.count()

            logger.info("INPUT_PROMOTIONS=%s", f"{promotion_rows:,}")
            logger.info("INPUT_EVENTS=%s", f"{event_rows:,}")
            logger.info("INPUT_CORRECTED_ORDER_LINES=%s", f"{order_rows:,}")

            # ---------------------------------------------------------
            # 2. Calculate actual promotion and ordinary-window metrics
            # ---------------------------------------------------------

            performance = build_promotion_performance(
                spark,
                promotions,
                events,
                orders,
                logger,
                cached=cached,
            )

            # Persist the small final result so validation and writing
            # do not recompute the large event and order aggregations.
            performance = performance.persist(
                StorageLevel.MEMORY_AND_DISK
            )
            cached.append(performance)

            performance_rows = validate_output(
                performance,
                promotions,
                promotion_count=promotion_rows,
            )

            logger.info(
                "VALIDATED_PROMOTION_ROWS=%s",
                f"{performance_rows:,}",
            )

            # ---------------------------------------------------------
            # 3. Align to the existing Iceberg output schema
            # ---------------------------------------------------------

            performance = align_to_existing_table(
                performance,
                OUTPUT_TABLE,
                OUTPUT_COLUMNS,
            )

            # ---------------------------------------------------------
            # 4. Compare by default. Refresh only on explicit request.
            # ---------------------------------------------------------

            if not args.publish:
                stored = spark.table(OUTPUT_TABLE).select(*OUTPUT_COLUMNS)
                if (performance.exceptAll(stored).head(1) or stored.exceptAll(performance).head(1)):
                    raise ValueError("Recomputed promotion rows differ from the published table")
                guard.finish()
                logger.info("PROMOTION_PARITY rows=%s differences=0", performance_rows)
                return

            logger.warning(
                "Replacing %s with the revised baseline definition.",
                OUTPUT_TABLE,
            )

            write_frame(guard, performance, OUTPUT_TABLE, overwrite=F.lit(True))

            actual_rows = (
                spark.table(OUTPUT_TABLE)
                .count()
            )

            logger.info(
                "READBACK table=%s expected=%s actual=%s",
                OUTPUT_TABLE,
                f"{performance_rows:,}",
                f"{actual_rows:,}",
            )

            if actual_rows != performance_rows:
                raise ValueError(
                    "Promotion performance read-back count mismatch: "
                    f"expected={performance_rows:,}, "
                    f"actual={actual_rows:,}"
                )

            # ---------------------------------------------------------
            # 5. Append run metadata
            # ---------------------------------------------------------

            finished_at = datetime.now(
                timezone.utc
            ).replace(tzinfo=None)

            runtime_seconds = (
                time.perf_counter() - started_clock
            )

            write_metadata(
                guard=guard,
                spark=spark,
                run_id=run_id,
                started_at=started_at,
                finished_at=finished_at,
                runtime_seconds=runtime_seconds,
                promotion_count=performance_rows,
                event_rows=event_rows,
                order_rows=order_rows,
            )

            if spark.table(METADATA_TABLE).filter(F.col("run_id") == run_id).count() != 1:
                raise ValueError("Expected one promotion metadata record for this run")
            guard.finish()
            logger.info(
                "JOB_SECONDS=%.1f",
                time.perf_counter() - started_clock,
            )

        except Exception as error:
            logger.exception(
                "JOB_ERROR=%s: %s",
                type(error).__name__,
                error,
            )
            raise

        finally:
            for dataframe in cached:
                try:
                    dataframe.unpersist(blocking=True)
                except Exception:
                    pass

            stop_spark_session(spark)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(
            f"JOB FAILED: {type(error).__name__}: {error}",
            file=sys.stderr,
        )
        sys.exit(1)
