
#!/usr/bin/env python3
"""Job 07: diagnose the possible app gateway timestamp offset.

This job is read-only. It compares purchase-event timestamps with corrected
order timestamps, tests the suspected one-hour app-channel offset, and measures
whether a hypothetical one-hour adjustment changes promotion-window attribution.

It does not modify or rebuild any Iceberg table.
"""

import sys
import time
from pathlib import Path

# Make the project root available before importing project modules.
WORK_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORK_ROOT))

from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType

from common.run_logging import run_log
from common.spark_session import build_spark_session, stop_spark_session


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

EVENTS_TABLE = "lake.curated.fact_clickstream_event"
ORDERS_TABLE = "lake.curated.fact_order_line_corrected"
PROMOTIONS_TABLE = "lake.curated.dim_promotion"

OUTPUT_DIR = WORK_ROOT / "outputs" / "gateway_diagnostic"

GATEWAY_START_DATE = "2025-03-01"
GATEWAY_END_DATE = "2026-04-30"

EXPECTED_OFFSET_SECONDS = 3600


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def require_tables(spark, table_names):
    """Stop early if a required Iceberg table is unavailable."""
    missing = [
        table_name
        for table_name in table_names
        if not spark.catalog.tableExists(table_name)
    ]

    if missing:
        raise RuntimeError(
            "Required Iceberg table(s) not found: " + ", ".join(missing)
        )


def log_count(dataframe, name, logger):
    """Count a DataFrame and write the result to the job log."""
    count = dataframe.count()
    logger.info("RESULT_COUNT name=%s rows=%s", name, f"{count:,}")
    return count


def write_csv(dataframe, name, logger):
    """Write a Spark DataFrame as CSV under the diagnostic output folder."""
    output_path = OUTPUT_DIR / name

    (
        dataframe.write
        .mode("overwrite")
        .option("header", True)
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .csv(str(output_path))
    )

    logger.info(
        "OUTPUT_WRITTEN name=%s path=%s",
        name,
        str(output_path),
    )


def promotion_codes_at_timestamp(
    order_timestamps,
    promotions,
    timestamp_column,
):
    """Return one row per order with promotion codes active at its timestamp.

    Promotion windows follow Job04's rule:
        timestamp >= starts_at_local
        timestamp < ends_at_local
    """
    matching = (
        order_timestamps.alias("o")
        .join(
            F.broadcast(promotions).alias("p"),
            (
                (F.col(f"o.{timestamp_column}") >= F.col("p.starts_at_local"))
                & (F.col(f"o.{timestamp_column}") < F.col("p.ends_at_local"))
            ),
            "left",
        )
        .groupBy(F.col("o.order_id"))
        .agg(
            F.sort_array(
                F.collect_set(F.col("p.promo_code"))
            ).alias("promo_codes")
        )
    )

    return matching


# ---------------------------------------------------------------------------
# Main diagnostic
# ---------------------------------------------------------------------------

def main():
    started_at = time.time()
    spark = None

    with run_log(
        "07_gateway_timestamp_diagnostic",
        dataset="curated Iceberg tables",
    ) as logger:

        from pyspark import StorageLevel
        cached = []
        try:
            spark = build_spark_session(
                "KloudKart-05A-Job07-GatewayTimestampDiagnostic"
            )

            spark.conf.set("spark.sql.session.timeZone", "UTC")

            logger.info("JOB_START Job07 gateway timestamp diagnostic")

            require_tables(
                spark,
                [
                    EVENTS_TABLE,
                    ORDERS_TABLE,
                    PROMOTIONS_TABLE,
                ],
            )

            logger.info(
                "TABLES_READ events=%s orders=%s promotions=%s",
                EVENTS_TABLE,
                ORDERS_TABLE,
                PROMOTIONS_TABLE,
            )

            # ---------------------------------------------------------------
            # 1. Read curated source tables
            # ---------------------------------------------------------------

            events = spark.table(EVENTS_TABLE)
            orders = spark.table(ORDERS_TABLE)
            promotions = spark.table(PROMOTIONS_TABLE)

            purchase_events = events.filter(
                F.col("event_type") == "purchase"
            )

            # ---------------------------------------------------------------
            # 2. Aggregate purchase events to one row per order
            # ---------------------------------------------------------------

            purchase_by_order = (
                purchase_events
                .filter(F.col("order_id").isNotNull())
                .groupBy("order_id")
                .agg(
                    F.count("*").alias("purchase_event_count"),
                    F.countDistinct("event_ts").alias(
                        "distinct_purchase_event_timestamps"
                    ),
                    F.min("event_ts").alias("purchase_event_ts"),
                    F.max("event_ts").alias("latest_purchase_event_ts"),
                    F.min("source_system").alias(
                        "purchase_event_source_system"
                    ),
                )
            )

            cached.append(purchase_by_order.persist(StorageLevel.DISK_ONLY))
            purchase_order_count = log_count(
                purchase_by_order,
                "orders_with_purchase_events",
                logger,
            )

            # ---------------------------------------------------------------
            # 3. Aggregate corrected order lines to one row per order
            # ---------------------------------------------------------------

            corrected_orders = (
                orders
                .filter(F.col("order_id").isNotNull())
                .groupBy("order_id")
                .agg(
                    F.count("*").alias("order_line_count"),
                    F.min("order_ts").alias("order_ts"),
                    F.max("order_ts").alias("latest_order_ts"),
                    F.countDistinct("order_ts").alias(
                        "distinct_order_timestamps"
                    ),
                    F.min("channel").alias("channel"),
                    F.countDistinct("channel").alias(
                        "distinct_order_channels"
                    ),
                    F.sum(
                        F.when(
                            F.col("finance_corrected") == True,
                            1,
                        ).otherwise(0)
                    ).alias("finance_corrected_line_count"),
                    F.min("source_system").alias("order_source_system"),
                    F.min("order_date").alias("order_date"),
                    F.min("order_month").alias("order_month"),
                )
            )

            cached.append(corrected_orders.persist(StorageLevel.DISK_ONLY))
            corrected_order_count = log_count(
                corrected_orders,
                "corrected_orders_at_order_level",
                logger,
            )

            # ---------------------------------------------------------------
            # 4. Join the two order-level summaries
            # ---------------------------------------------------------------

            matched_orders = (
                corrected_orders.alias("o")
                .join(
                    purchase_by_order.alias("e"),
                    on="order_id",
                    how="inner",
                )
                .select(
                    F.col("order_id"),
                    F.col("o.order_ts"),
                    F.col("o.latest_order_ts"),
                    F.col("o.order_line_count"),
                    F.col("o.distinct_order_timestamps"),
                    F.col("o.channel"),
                    F.col("o.distinct_order_channels"),
                    F.col("o.finance_corrected_line_count"),
                    F.col("o.order_source_system"),
                    F.col("o.order_date"),
                    F.col("o.order_month"),
                    F.col("e.purchase_event_ts"),
                    F.col("e.latest_purchase_event_ts"),
                    F.col("e.purchase_event_count"),
                    F.col("e.distinct_purchase_event_timestamps"),
                    F.col("e.purchase_event_source_system"),
                )
                .withColumn(
                    "timestamp_difference_seconds",
                    F.unix_timestamp("order_ts")
                    - F.unix_timestamp("purchase_event_ts"),
                )
                .withColumn(
                    "timestamp_difference_category",
                    F.when(
                        F.col("timestamp_difference_seconds") == 0,
                        F.lit("zero_seconds"),
                    )
                    .when(
                        F.col("timestamp_difference_seconds")
                        == EXPECTED_OFFSET_SECONDS,
                        F.lit("plus_3600_seconds"),
                    )
                    .when(
                        F.col("timestamp_difference_seconds")
                        == -EXPECTED_OFFSET_SECONDS,
                        F.lit("minus_3600_seconds"),
                    )
                    .otherwise(F.lit("other_difference")),
                )
                .withColumn(
                    "ambiguous_purchase_event_match",
                    F.col("distinct_purchase_event_timestamps") > 1,
                )
                .withColumn(
                    "ambiguous_order_timestamp",
                    F.col("distinct_order_timestamps") > 1,
                )
                .withColumn(
                    "ambiguous_order_channel",
                    F.col("distinct_order_channels") > 1,
                )
            )

            cached.append(matched_orders.persist(StorageLevel.DISK_ONLY))
            matched_order_count = log_count(
                matched_orders,
                "matched_orders",
                logger,
            )

            # ---------------------------------------------------------------
            # 5. Timestamp difference summary
            # ---------------------------------------------------------------

            timestamp_summary = (
                matched_orders
                .groupBy("timestamp_difference_category")
                .agg(
                    F.count("*").alias("order_count"),
                    F.sum("order_line_count").alias("order_line_count"),
                    F.sum("finance_corrected_line_count").alias(
                        "finance_corrected_line_count"
                    ),
                    F.sum(
                        F.when(
                            F.col("ambiguous_purchase_event_match"),
                            1,
                        ).otherwise(0)
                    ).alias("orders_with_multiple_purchase_timestamps"),
                    F.sum(
                        F.when(
                            F.col("ambiguous_order_timestamp"),
                            1,
                        ).otherwise(0)
                    ).alias("orders_with_multiple_order_timestamps"),
                    F.sum(
                        F.when(
                            F.col("ambiguous_order_channel"),
                            1,
                        ).otherwise(0)
                    ).alias("orders_with_multiple_channels"),
                )
                .orderBy("timestamp_difference_category")
            )

            write_csv(
                timestamp_summary,
                "timestamp_difference_summary",
                logger,
            )

            # ---------------------------------------------------------------
            # 6. Identify the gateway candidate population
            # ---------------------------------------------------------------

            gateway_candidates = (
                matched_orders
                .filter(F.col("channel") == "app")
                .filter(
                    F.to_date("purchase_event_ts").between(
                        F.lit(GATEWAY_START_DATE),
                        F.lit(GATEWAY_END_DATE),
                    )
                )
                .withColumn(
                    "hypothetical_order_ts_minus_one_hour",
                    F.expr("order_ts - INTERVAL 1 HOUR"),
                )
                .withColumn(
                    "hypothetical_difference_after_minus_one_hour",
                    F.unix_timestamp(
                        "hypothetical_order_ts_minus_one_hour"
                    )
                    - F.unix_timestamp("purchase_event_ts"),
                )
                .withColumn(
                    "matches_purchase_event_after_minus_one_hour",
                    F.col(
                        "hypothetical_difference_after_minus_one_hour"
                    ) == 0,
                )
            )

            cached.append(gateway_candidates.persist(StorageLevel.DISK_ONLY))
            gateway_candidate_count = log_count(
                gateway_candidates,
                "gateway_candidate_orders",
                logger,
            )

            # ---------------------------------------------------------------
            # 7. Promotion attribution at actual order time
            # ---------------------------------------------------------------

            actual_timestamps = gateway_candidates.select(
                "order_id",
                F.col("order_ts").alias("comparison_ts"),
            )

            actual_promotion_codes = (
                promotion_codes_at_timestamp(
                    actual_timestamps,
                    promotions,
                    "comparison_ts",
                )
                .withColumnRenamed(
                    "promo_codes",
                    "actual_promo_codes",
                )
            )

            # ---------------------------------------------------------------
            # 8. Promotion attribution after hypothetical -1 hour
            # ---------------------------------------------------------------

            hypothetical_timestamps = gateway_candidates.select(
                "order_id",
                F.col(
                    "hypothetical_order_ts_minus_one_hour"
                ).alias("comparison_ts"),
            )

            hypothetical_promotion_codes = (
                promotion_codes_at_timestamp(
                    hypothetical_timestamps,
                    promotions,
                    "comparison_ts",
                )
                .withColumnRenamed(
                    "promo_codes",
                    "hypothetical_promo_codes",
                )
            )

            # ---------------------------------------------------------------
            # 9. Compare actual and hypothetical promotion attribution
            # ---------------------------------------------------------------

            empty_string_array = F.array().cast(
                ArrayType(StringType())
            )

            attribution_comparison = (
                gateway_candidates
                .join(
                    actual_promotion_codes,
                    on="order_id",
                    how="left",
                )
                .join(
                    hypothetical_promotion_codes,
                    on="order_id",
                    how="left",
                )
                .withColumn(
                    "actual_promo_codes",
                    F.coalesce(
                        F.col("actual_promo_codes"),
                        empty_string_array,
                    ),
                )
                .withColumn(
                    "hypothetical_promo_codes",
                    F.coalesce(
                        F.col("hypothetical_promo_codes"),
                        empty_string_array,
                    ),
                )
                .withColumn(
                    "promotion_attribution_changed",
                    ~F.col("actual_promo_codes").eqNullSafe(
                        F.col("hypothetical_promo_codes")
                    ),
                )
            )

            cached.append(attribution_comparison.persist(StorageLevel.DISK_ONLY))
            changed_attributions = attribution_comparison.filter(
                F.col("promotion_attribution_changed")
            )

            changed_attribution_count = log_count(
                changed_attributions,
                "orders_with_changed_promotion_attribution",
                logger,
            )

            # ---------------------------------------------------------------
            # 10. Promotion attribution summary
            # ---------------------------------------------------------------

            attribution_summary = (
                attribution_comparison
                .groupBy("promotion_attribution_changed")
                .agg(
                    F.count("*").alias("order_count"),
                    F.sum("order_line_count").alias("order_line_count"),
                    F.sum("finance_corrected_line_count").alias(
                        "finance_corrected_line_count"
                    ),
                    F.sum(
                        F.when(
                            F.col(
                                "matches_purchase_event_after_minus_one_hour"
                            ),
                            1,
                        ).otherwise(0)
                    ).alias("orders_aligned_after_minus_one_hour"),
                )
                .orderBy("promotion_attribution_changed")
            )

            write_csv(
                attribution_summary,
                "promotion_attribution_summary",
                logger,
            )

            # ---------------------------------------------------------------
            # 11. Export changed-order details
            # ---------------------------------------------------------------

            attribution_changes_csv = (
                changed_attributions
                .withColumn(
                    "actual_promo_codes",
                    F.to_json(F.col("actual_promo_codes")),
                )
                .withColumn(
                    "hypothetical_promo_codes",
                    F.to_json(F.col("hypothetical_promo_codes")),
                )
            )

            write_csv(
                attribution_changes_csv,
                "promotion_attribution_changed_orders",
                logger,
            )

            # ---------------------------------------------------------------
            # 12. Export gateway candidate order details
            # ---------------------------------------------------------------

            candidate_details = gateway_candidates.select(
                "order_id",
                "channel",
                "order_date",
                "order_month",
                "order_ts",
                "purchase_event_ts",
                "timestamp_difference_seconds",
                "timestamp_difference_category",
                "hypothetical_order_ts_minus_one_hour",
                "hypothetical_difference_after_minus_one_hour",
                "matches_purchase_event_after_minus_one_hour",
                "order_line_count",
                "finance_corrected_line_count",
                "purchase_event_count",
                "distinct_purchase_event_timestamps",
                "distinct_order_timestamps",
                "distinct_order_channels",
                "ambiguous_purchase_event_match",
                "ambiguous_order_timestamp",
                "ambiguous_order_channel",
            )

            write_csv(
                candidate_details,
                "gateway_candidate_order_details",
                logger,
            )

            # ---------------------------------------------------------------
            # 13. Reconcile unmatched orders and purchase events
            # ---------------------------------------------------------------

            orders_without_purchase_event = (
                corrected_orders
                .join(
                    purchase_by_order.select("order_id"),
                    on="order_id",
                    how="left_anti",
                )
            )

            purchase_events_without_order = (
                purchase_by_order
                .join(
                    corrected_orders.select("order_id"),
                    on="order_id",
                    how="left_anti",
                )
            )

            orders_without_event_count = log_count(
                orders_without_purchase_event,
                "orders_without_purchase_event",
                logger,
            )

            events_without_order_count = log_count(
                purchase_events_without_order,
                "purchase_events_without_order",
                logger,
            )

            reconciliation_summary = spark.createDataFrame(
                [
                    ("orders_with_purchase_events", purchase_order_count),
                    ("corrected_orders_at_order_level", corrected_order_count),
                    ("matched_orders", matched_order_count),
                    ("gateway_candidate_orders", gateway_candidate_count),
                    (
                        "orders_with_changed_promotion_attribution",
                        changed_attribution_count,
                    ),
                    ("orders_without_purchase_event", orders_without_event_count),
                    ("purchase_events_without_order", events_without_order_count),
                ],
                schema=[
                    "metric",
                    "row_count",
                ],
            )

            write_csv(
                reconciliation_summary,
                "diagnostic_reconciliation_summary",
                logger,
            )

            # ---------------------------------------------------------------
            # 14. Finish
            # ---------------------------------------------------------------

            duration = time.time() - started_at

            logger.info(
                "JOB_COMPLETE Job07 gateway timestamp diagnostic "
                "duration_seconds=%.1f",
                duration,
            )

            logger.info(
                "RESULT_SUMMARY purchase_event_orders=%s "
                "corrected_orders=%s matched_orders=%s "
                "gateway_candidates=%s changed_attributions=%s",
                f"{purchase_order_count:,}",
                f"{corrected_order_count:,}",
                f"{matched_order_count:,}",
                f"{gateway_candidate_count:,}",
                f"{changed_attribution_count:,}",
            )

        except Exception as exc:
            logger.exception(
                "STATUS=FAILED ERROR=%s: %s",
                type(exc).__name__,
                str(exc),
            )
            raise

        finally:
            for frame in reversed(cached):
                frame.unpersist()
            if spark is not None:
                stop_spark_session(spark)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(
            "JOB FAILED: "
            f"{type(error).__name__}: {error}",
            file=sys.stderr,
        )
        sys.exit(1)
