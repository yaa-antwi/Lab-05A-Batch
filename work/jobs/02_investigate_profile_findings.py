
#!/usr/bin/env python3
"""Job 02: Deep investigation of Job 01 findings. Read-only."""

import sys
import traceback
from pathlib import Path

WORK_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORK_DIR))

from pyspark.sql import functions as F

from common import config
from common.run_logging import run_log
from common.source_readers import read_all_sources
from common.spark_session import build_spark_session, stop_spark_session


def show(logger, title, dataframe, limit=20):
    """Log a result count and a limited sample."""
    logger.info(f"\n--- {title} ---")

    total = dataframe.count()
    logger.info(f"Total records: {total:,}")

    rows = dataframe.limit(limit).collect()

    if not rows:
        logger.info("No records found.")
        return

    for row in rows:
        logger.info(str(row.asDict(recursive=True)))


def unique_records(dataframe, keys):
    """Return records whose key occurs exactly once."""
    if isinstance(keys, str):
        keys = [keys]

    unique_keys = (
        dataframe.groupBy(*keys)
        .count()
        .filter(F.col("count") == 1)
        .select(*keys)
    )

    return dataframe.join(unique_keys, keys, "inner")


def duplicate_keys(dataframe, keys):
    """Return keys occurring more than once."""
    return (
        dataframe.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
    )


def investigate_resends(logger, events):
    logger.info("\n========== RESEND INVESTIGATION ==========")

    resend = events.filter(
        F.col("source_file").contains("resend")
    )

    original = events.filter(
        ~F.col("source_file").contains("resend")
    )

    fields = [
        "session_id", "customer_id", "product_id", "event_type",
        "event_ts", "price_pesewas", "device", "city",
        "referrer", "order_id", "app_version",
    ]

    keys = ["event_id"]

    show(
        logger,
        "Duplicate event IDs in original clickstream",
        duplicate_keys(original, keys),
    )

    show(
        logger,
        "Duplicate event IDs in resend files",
        duplicate_keys(resend, keys),
    )

    original_unique = unique_records(original, keys).alias("o")
    resend_unique = unique_records(resend, keys).alias("r")

    original_only = original_unique.join(
        resend_unique,
        "event_id",
        "left_anti",
    )

    resend_only = resend_unique.join(
        original_unique,
        "event_id",
        "left_anti",
    )

    show(logger, "Original events without a resend match", original_only)
    show(logger, "Resend events without an original match", resend_only)

    comparison = original_unique.join(
        resend_unique,
        "event_id",
        "inner",
    )

    differences = [
        F.count(
            F.when(
                ~F.col(f"o.{field}").eqNullSafe(F.col(f"r.{field}")),
                1,
            )
        ).alias(field)
        for field in fields
    ]

    show(
        logger,
        "Resend field differences (zero means exact matches)",
        comparison.agg(*differences),
    )

    logger.info(
        f"Original unique events: {original_unique.count():,}"
    )
    logger.info(
        f"Resend unique events: {resend_unique.count():,}"
    )
    logger.info(
        f"One-to-one event pairs compared: {comparison.count():,}"
    )


def investigate_reexports(logger, orders):
    logger.info("\n========== ORDER RE-EXPORT INVESTIGATION ==========")

    # Compare the complete export dates first.
    # The generator identifies these as the November export and re-export.
    original_all = orders.filter(
        F.to_date("exported_at") == "2025-12-02"
    )

    reexport_all = orders.filter(
        F.to_date("exported_at") == "2026-01-05"
    )

    # Separately identify records whose order timestamps are outside
    # November 2025. This helps explain any difference from the
    # earlier November-restricted comparison.
    november_start = F.lit("2025-11-01").cast("date")
    december_start = F.lit("2025-12-01").cast("date")

    for name, dataframe in [
        ("Original export", original_all),
        ("January re-export", reexport_all),
    ]:
        outside_november = dataframe.filter(
            (F.to_date("order_ts") < november_start)
            | (F.to_date("order_ts") >= december_start)
            | F.to_date("order_ts").isNull()
        )

        show(
            logger,
            f"{name}: order timestamps outside November 2025",
            outside_november.select(
                "order_id", "line_no", "order_ts", "exported_at"
            ),
        )

        show(
            logger,
            f"{name}: duplicate order-line keys",
            duplicate_keys(dataframe, ["order_id", "line_no"]),
        )

    keys = ["order_id", "line_no"]

    original = unique_records(original_all, keys).alias("o")
    reexport = unique_records(reexport_all, keys).alias("r")

    original_only = original.join(
        reexport,
        keys,
        "left_anti",
    )

    reexport_only = reexport.join(
        original,
        keys,
        "left_anti",
    )

    show(
        logger,
        "Original export keys without a January re-export match",
        original_only,
    )

    show(
        logger,
        "January re-export keys without an original match",
        reexport_only,
    )

    comparison = original.join(reexport, keys, "inner")

    fields = [
        "customer_id", "product_id", "quantity", "unit_price_ghs",
        "discount_ghs", "promo_code", "order_ts", "channel",
        "city", "status",
    ]

    differences = [
        F.count(
            F.when(
                ~F.col(f"o.{field}").eqNullSafe(F.col(f"r.{field}")),
                1,
            )
        ).alias(field)
        for field in fields
    ]

    show(
        logger,
        "Complete export field differences",
        comparison.agg(*differences),
    )

    changed_conditions = [
        ~F.col(f"o.{field}").eqNullSafe(F.col(f"r.{field}"))
        for field in fields
    ]

    any_changed = changed_conditions[0]
    for condition in changed_conditions[1:]:
        any_changed = any_changed | condition

    other_fields = [field for field in fields if field != "status"]

    other_changed_conditions = [
        ~F.col(f"o.{field}").eqNullSafe(F.col(f"r.{field}"))
        for field in other_fields
    ]

    other_changed = other_changed_conditions[0]
    for condition in other_changed_conditions[1:]:
        other_changed = other_changed | condition

    status_changed = ~F.col("o.status").eqNullSafe(
        F.col("r.status")
    )

    status_only = comparison.filter(
        status_changed & ~other_changed
    )

    other_changed_rows = comparison.filter(other_changed)

    unchanged = comparison.filter(~any_changed)

    show(
        logger,
        "Order lines with status-only changes",
        status_only.select(
            "order_id",
            "line_no",
            F.col("o.status").alias("original_status"),
            F.col("r.status").alias("reexport_status"),
        ),
    )

    show(
        logger,
        "Order lines with changes outside status",
        other_changed_rows.select(
            "order_id",
            "line_no",
            *[
                F.col(f"o.{field}").alias(f"original_{field}")
                for field in other_fields
            ],
            *[
                F.col(f"r.{field}").alias(f"reexport_{field}")
                for field in other_fields
            ],
        ),
    )

    logger.info(f"Original export rows: {original_all.count():,}")
    logger.info(f"January re-export rows: {reexport_all.count():,}")
    logger.info(f"Unique original keys: {original.count():,}")
    logger.info(f"Unique re-export keys: {reexport.count():,}")
    logger.info(f"Matched order-line keys: {comparison.count():,}")
    logger.info(f"Unchanged matched lines: {unchanged.count():,}")
    logger.info(f"Status-only changed lines: {status_only.count():,}")
    logger.info(
        f"Lines with changes outside status: {other_changed_rows.count():,}"
    )


def investigate_finance(logger, finance, orders):
    logger.info("\n========== FINANCE CORRECTION INVESTIGATION ==========")

    finance_amounts = finance.withColumn(
        "amount_ghs",
        F.col("correct_discount_ghs").cast("decimal(12,2)"),
    )

    show(
        logger,
        "Finance rows with invalid or unparseable amounts",
        finance_amounts.filter(F.col("amount_ghs").isNull()),
    )

    finance_keys = (
        finance_amounts
        .withColumn("line_no_key", F.col("line_no").cast("string"))
        .groupBy("order_id", "line_no_key")
        .agg(
            F.count("*").alias("correction_rows"),
            F.countDistinct(
                F.struct("correct_discount_ghs", "reason", "raised_on")
            ).alias("correction_versions"),
            F.collect_set("reason").alias("reasons"),
        )
    )

    show(
        logger,
        "Repeated Finance correction keys",
        finance_keys.filter(F.col("correction_rows") > 1),
    )

    # Check whether repeated correction rows have identical payloads.
    repeated_payloads = (
        finance_amounts
        .withColumn("line_no_key", F.col("line_no").cast("string"))
        .groupBy(
            "order_id",
            "line_no_key",
            "correct_discount_ghs",
            "reason",
            "raised_on",
        )
        .count()
        .filter(F.col("count") > 1)
    )

    show(
        logger,
        "Repeated identical Finance correction payloads",
        repeated_payloads,
    )

    order_keys = (
        orders
        .withColumn("line_no_key", F.col("line_no").cast("string"))
        .groupBy("order_id", "line_no_key")
        .agg(
            F.count("*").alias("order_rows"),
            F.countDistinct(
                F.struct(
                    "customer_id", "product_id", "quantity",
                    "unit_price_ghs", "discount_ghs", "promo_code",
                    "order_ts", "channel", "city", "status",
                )
            ).alias("order_versions"),
        )
    )

    matched = finance_keys.join(
        order_keys,
        ["order_id", "line_no_key"],
        "inner",
    )

    unmatched = finance_keys.join(
        order_keys,
        ["order_id", "line_no_key"],
        "left_anti",
    )

    show(logger, "Finance keys matched to platform orders", matched)
    show(logger, "Finance keys without a platform order match", unmatched)

    logger.info(f"Finance correction rows: {finance.count():,}")
    logger.info(f"Distinct Finance correction keys: {finance_keys.count():,}")
    logger.info(f"Matched distinct correction keys: {matched.count():,}")
    logger.info(f"Unmatched distinct correction keys: {unmatched.count():,}")

    show(
        logger,
        "Finance correction amounts and reasons",
        finance_amounts.groupBy("reason").agg(
            F.count("*").alias("rows"),
            F.min("amount_ghs").alias("minimum_amount"),
            F.max("amount_ghs").alias("maximum_amount"),
            F.sum(
                F.when(F.col("amount_ghs").isNull(), 1).otherwise(0)
            ).alias("invalid_amount_rows"),
            F.sum("amount_ghs").alias("total_amount_ghs"),
        ),
    )


def investigate_promotions(logger, promotions, products):
    logger.info("\n========== PROMOTION INVESTIGATION ==========")

    parsed = (
        promotions
        .withColumn(
            "hero_id",
            F.expr("try_cast(hero_product_id AS INT)"),
        )
        .withColumn(
            "start_time",
            F.to_timestamp("starts_at_local", "yyyy-MM-dd HH:mm"),
        )
        .withColumn(
            "end_time",
            F.to_timestamp("ends_at_local", "yyyy-MM-dd HH:mm"),
        )
    )

    invalid = parsed.filter(
        F.col("hero_id").isNull()
        | F.col("start_time").isNull()
        | F.col("end_time").isNull()
        | (F.col("start_time") >= F.col("end_time"))
    )

    show(logger, "Invalid promotion IDs or time windows", invalid)

    unmatched = (
        parsed.filter(F.col("hero_id").isNotNull())
        .join(
            products.select("product_id"),
            F.col("hero_id") == F.col("product_id"),
            "left_anti",
        )
    )

    show(
        logger,
        "Promotion hero products missing from products",
        unmatched,
    )

    valid = parsed.filter(
        F.col("start_time").isNotNull()
        & F.col("end_time").isNotNull()
        & (F.col("start_time") < F.col("end_time"))
    )

    a = valid.alias("a")
    b = valid.alias("b")

    overlaps = a.join(
        b,
        (F.col("a.promo_code") < F.col("b.promo_code"))
        & (F.col("a.start_time") < F.col("b.end_time"))
        & (F.col("a.end_time") > F.col("b.start_time")),
        "inner",
    ).select(
        F.col("a.promo_code").alias("promotion_one"),
        F.col("b.promo_code").alias("promotion_two"),
        F.col("a.start_time").alias("promotion_one_start"),
        F.col("a.end_time").alias("promotion_one_end"),
        F.col("b.start_time").alias("promotion_two_start"),
        F.col("b.end_time").alias("promotion_two_end"),
    )

    show(logger, "Overlapping promotion windows", overlaps)


def investigate_clickstream_orders(
    logger, events, own_orders, other_orders, name
):
    logger.info(f"\n========== {name.upper()} CLICKSTREAM ORDER REFERENCES ==========")

    event_ids = (
        events.filter(F.col("order_id").isNotNull())
        .select("order_id")
        .distinct()
    )

    own_ids = own_orders.select("order_id").distinct()
    other_ids = other_orders.select("order_id").distinct()

    unmatched_own = event_ids.join(
        own_ids,
        "order_id",
        "left_anti",
    )

    unmatched_both = unmatched_own.join(
        other_ids,
        "order_id",
        "left_anti",
    )

    matched_other = unmatched_own.join(
        other_ids,
        "order_id",
        "inner",
    )

    show(
        logger,
        f"{name}: distinct clickstream order IDs unmatched in own orders",
        unmatched_own,
    )

    show(
        logger,
        f"{name}: unmatched IDs found in the other order dataset",
        matched_other,
    )

    show(
        logger,
        f"{name}: IDs unmatched in either order dataset",
        unmatched_both,
    )

    unmatched_events = events.join(
        unmatched_own,
        "order_id",
        "inner",
    )

    show(
        logger,
        f"{name}: unmatched clickstream events by event type",
        unmatched_events.groupBy("event_type").agg(
            F.count("*").alias("event_rows"),
            F.countDistinct("order_id").alias("distinct_order_ids"),
            F.min("event_ts").alias("first_event"),
            F.max("event_ts").alias("last_event"),
        ),
    )

    show(
        logger,
        f"{name}: sample unmatched clickstream event records",
        unmatched_events.select(
            "event_id", "order_id", "event_type",
            "event_ts", "source_file",
        ),
        10,
    )

    logger.info(
        f"{name} distinct clickstream order IDs: {event_ids.count():,}"
    )
    logger.info(
        f"{name} IDs unmatched in own orders: {unmatched_own.count():,}"
    )
    logger.info(
        f"{name} IDs found in other order dataset: {matched_other.count():,}"
    )
    logger.info(
        f"{name} IDs unmatched in both datasets: {unmatched_both.count():,}"
    )
    logger.info(
        f"{name} unmatched event rows: {unmatched_events.count():,}"
    )


def investigate_order_values(logger, orders, name):
    logger.info(f"\n========== {name.upper()} NUMERIC INVESTIGATION ==========")

    # Extended line value is quantity multiplied by unit price.
    # A discount greater than unit price is not necessarily invalid.
    checked = (
        orders
        .withColumn(
            "extended_value_ghs",
            F.col("quantity") * F.col("unit_price_ghs"),
        )
        .withColumn(
            "is_freegift",
            F.col("promo_code") == "FREEGIFT",
        )
    )

    zero_price = F.col("unit_price_ghs") == 0
    negative_price = F.col("unit_price_ghs") < 0
    negative_discount = F.col("discount_ghs") < 0
    nonpositive_quantity = F.col("quantity") <= 0
    quantity_200 = F.col("quantity") == 200
    quantity_above_200 = F.col("quantity") > 200

    discount_above_unit = (
        F.col("discount_ghs") > F.col("unit_price_ghs")
    )

    discount_within_extended = (
        F.col("discount_ghs") <= F.col("extended_value_ghs")
    )

    discount_above_extended = (
        F.col("discount_ghs") > F.col("extended_value_ghs")
    )

    summary = checked.agg(
        F.count("*").alias("total_order_lines"),
        F.count(F.when(zero_price & F.col("is_freegift"), 1))
        .alias("zero_price_freegift_lines"),
        F.count(F.when(zero_price & ~F.col("is_freegift"), 1))
        .alias("zero_price_non_freegift_lines"),
        F.count(F.when(negative_price, 1)).alias("negative_unit_prices"),
        F.count(F.when(negative_discount, 1)).alias("negative_discounts"),
        F.count(F.when(nonpositive_quantity, 1))
        .alias("nonpositive_quantities"),
        F.count(F.when(quantity_200, 1)).alias("quantity_200_lines"),
        F.count(F.when(quantity_above_200, 1))
        .alias("quantity_above_200_lines"),
        F.count(
            F.when(
                discount_above_unit & discount_within_extended,
                1,
            )
        ).alias("discount_above_unit_price_but_within_line_value"),
        F.count(F.when(discount_above_extended, 1))
        .alias("discount_above_extended_line_value"),
    )

    show(logger, f"{name}: numeric investigation summary", summary)

    show(
        logger,
        f"{name}: zero-price lines not marked FREEGIFT",
        checked.filter(zero_price & ~F.col("is_freegift")).select(
            "order_id", "line_no", "product_id", "quantity",
            "unit_price_ghs", "discount_ghs", "promo_code",
            "channel", "source_file",
        ),
    )

    show(
        logger,
        f"{name}: discounts above unit price but within extended value",
        checked.filter(
            discount_above_unit & discount_within_extended
        ).select(
            "order_id", "line_no", "product_id", "quantity",
            "unit_price_ghs", "extended_value_ghs",
            "discount_ghs", "promo_code", "channel",
        ),
    )

    show(
        logger,
        f"{name}: discounts above extended line value",
        checked.filter(discount_above_extended).select(
            "order_id", "line_no", "product_id", "quantity",
            "unit_price_ghs", "extended_value_ghs",
            "discount_ghs", "promo_code", "channel",
        ),
    )

    show(
        logger,
        f"{name}: negative or nonpositive values",
        checked.filter(
            negative_price
            | negative_discount
            | nonpositive_quantity
        ).select(
            "order_id", "line_no", "product_id", "quantity",
            "unit_price_ghs", "discount_ghs", "promo_code",
            "channel", "source_file",
        ),
    )


def main():
    data_root = (
        sys.argv[1]
        if len(sys.argv) > 1
        else str(config.DATA_DIR)
    )

    with run_log(
        "02_investigate_profile_findings",
        log_folder=config.LOG_DIR,
        data_root=data_root,
    ) as logger:

        spark = None

        try:
            spark = build_spark_session(
                "KK_05A_Job_02_Investigations"
            )

            sources = read_all_sources(spark, data_root)

            logger.info("JOB 02 DEEPER INVESTIGATIONS STARTED")
            logger.info(
                "Read-only. No source data is changed, combined, or written."
            )

            investigate_resends(
                logger,
                sources["platform_clickstream"],
            )

            investigate_reexports(
                logger,
                sources["platform_orders"],
            )

            investigate_finance(
                logger,
                sources["finance_corrections"],
                sources["platform_orders"],
            )

            investigate_promotions(
                logger,
                sources["promotions"],
                sources["products"],
            )

            investigate_clickstream_orders(
                logger,
                sources["legacy_clickstream"],
                sources["legacy_orders"],
                sources["platform_orders"],
                "Legacy",
            )

            investigate_clickstream_orders(
                logger,
                sources["platform_clickstream"],
                sources["platform_orders"],
                sources["legacy_orders"],
                "Platform",
            )

            investigate_order_values(
                logger,
                sources["legacy_orders"],
                "Legacy orders",
            )

            investigate_order_values(
                logger,
                sources["platform_orders"],
                "Platform orders",
            )

            logger.info("JOB 02 DEEPER INVESTIGATIONS COMPLETED")

        except Exception:
            logger.error(traceback.format_exc())
            raise

        finally:
            if spark is not None:
                stop_spark_session(spark)


if __name__ == "__main__":
    main()
