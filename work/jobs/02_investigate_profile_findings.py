
#!/usr/bin/env python3
"""Job 02: Investigate Job 01 findings. Read-only."""

import sys
import time
import traceback
from contextlib import contextmanager
from pathlib import Path

WORK_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORK_DIR))

from common.spark_results import bounded_rows

from pyspark import StorageLevel
from pyspark.sql import functions as F

from common import config
from common.run_logging import run_log
from common.source_readers import read_all_sources
from common.spark_session import build_spark_session, stop_spark_session


@contextmanager
def timed_section(logger, name):
    """Log the elapsed time for an investigation."""
    started = time.perf_counter()
    logger.info(f"START: {name}")

    try:
        yield
    finally:
        elapsed = time.perf_counter() - started
        logger.info(
            f"END: {name}; DURATION_SECONDS={elapsed:.1f}"
        )


def log_sample(logger, title, dataframe, limit=10):
    """Log a limited sample without counting the full dataset."""
    logger.info(f"\n--- {title}; sample up to {limit} ---")

    rows = dataframe.take(limit)

    if not rows:
        logger.info("No records found.")
        return

    for row in rows:
        logger.info(str(row.asDict(recursive=True)))


def log_summary(logger, title, dataframe):
    """Execute and log a small summary result."""
    logger.info(f"\n--- {title} ---")

    for row in bounded_rows(dataframe, 256):
        logger.info(str(row.asDict(recursive=True)))


def key_groups(dataframe, keys, payload_columns):
    """Group by keys and retain one payload for each key."""
    return dataframe.groupBy(*keys).agg(
        F.count("*").alias("_rows"),
        *[
            F.first(F.col(column), ignorenulls=False).alias(column)
            for column in payload_columns
        ],
    )


def unique_key_rows(grouped, keys):
    """Keep complete keys that occur exactly once."""
    complete_key = F.lit(True)

    for key in keys:
        complete_key = complete_key & F.col(key).isNotNull()

    return grouped.filter(
        (F.col("_rows") == 1) & complete_key
    ).drop("_rows")


def log_key_group_summary(logger, title, grouped):
    """Report key groups, repeated groups and excess rows."""
    log_summary(
        logger,
        title,
        grouped.agg(
            F.sum("_rows").alias("source_rows"),
            F.count("*").alias("distinct_key_groups"),
            F.sum(
                F.when(F.col("_rows") > 1, 1).otherwise(0)
            ).alias("repeated_key_groups"),
            F.sum(
                F.when(
                    F.col("_rows") > 1,
                    F.col("_rows") - 1,
                ).otherwise(0)
            ).alias("excess_rows"),
            F.max("_rows").alias("maximum_rows_per_key"),
        ),
    )


def log_key_coverage(logger, title, grouped, keys):
    """Report rows with incomplete and complete keys."""
    incomplete = F.lit(False)

    for key in keys:
        incomplete = incomplete | F.col(key).isNull()

    log_summary(
        logger,
        title,
        grouped.agg(
            F.sum(
                F.when(incomplete, F.col("_rows")).otherwise(0)
            ).alias("rows_with_incomplete_keys"),
            F.sum(
                F.when(~incomplete, F.col("_rows")).otherwise(0)
            ).alias("rows_with_complete_keys"),
        ),
    )


def investigate_resends(logger, events):
    logger.info("\n========== RESEND INVESTIGATION ==========")

    resend_condition = F.col("source_file").contains("resend")

    resend = events.filter(resend_condition)

    payload = [
        "session_id",
        "customer_id",
        "product_id",
        "event_type",
        "event_ts",
        "price_pesewas",
        "device",
        "city",
        "referrer",
        "order_id",
        "app_version",
    ]

    resend_groups = None
    original_groups = None

    try:
        # The resend file is much smaller than the complete event history.
        resend_groups = key_groups(
            resend,
            ["event_id"],
            payload,
        ).persist(StorageLevel.DISK_ONLY)

        log_key_group_summary(
            logger,
            "Resend event key summary",
            resend_groups,
        )

        # Only retrieve original events whose IDs occur in the resend.
        resend_ids = resend_groups.select("event_id")

        original_matches = (
            events.filter(~resend_condition)
            .join(resend_ids, "event_id", "left_semi")
        )

        original_groups = key_groups(
            original_matches,
            ["event_id"],
            payload,
        ).persist(StorageLevel.DISK_ONLY)

        log_key_group_summary(
            logger,
            "Original records matching resend IDs",
            original_groups,
        )

        resend_unique = unique_key_rows(
            resend_groups,
            ["event_id"],
        )

        original_unique = unique_key_rows(
            original_groups,
            ["event_id"],
        )

        unmatched_resend = resend_unique.join(
            original_unique.select("event_id"),
            "event_id",
            "left_anti",
        )

        comparison = (
            original_unique.alias("l")
            .join(
                resend_unique.alias("r"),
                "event_id",
                "inner",
            )
        )

        differences = [
            F.count(
                F.when(
                    ~F.col(f"l.{field}").eqNullSafe(
                        F.col(f"r.{field}")
                    ),
                    1,
                )
            ).alias(f"{field}_changed")
            for field in payload
        ]

        log_summary(
            logger,
            "Unique original and resend event comparison",
            comparison.agg(
                F.count("*").alias("matched_unique_event_pairs"),
                *differences,
            ),
        )

        log_sample(
            logger,
            "Resend IDs without one unique original match",
            unmatched_resend,
        )

        log_sample(
            logger,
            "Repeated resend event IDs",
            resend_groups.filter(F.col("_rows") > 1),
        )

        log_sample(
            logger,
            "Repeated original records among resend IDs",
            original_groups.filter(F.col("_rows") > 1),
        )

    finally:
        if original_groups is not None:
            original_groups.unpersist(blocking=True)

        if resend_groups is not None:
            resend_groups.unpersist(blocking=True)


def investigate_reexports(logger, orders):
    logger.info("\n========== ORDER RE-EXPORT INVESTIGATION ==========")

    original_all = orders.filter(
        F.to_date("exported_at")
        == F.lit("2025-12-02").cast("date")
    )

    reexport_all = orders.filter(
        F.to_date("exported_at")
        == F.lit("2026-01-05").cast("date")
    )

    keys = ["order_id", "line_no"]

    fields = [
        "customer_id",
        "product_id",
        "quantity",
        "unit_price_ghs",
        "discount_ghs",
        "promo_code",
        "order_ts",
        "channel",
        "city",
        "status",
    ]

    november_start = F.lit("2025-11-01").cast("date")
    december_start = F.lit("2025-12-01").cast("date")

    original_groups = None
    reexport_groups = None

    try:
        for name, dataframe in [
            ("Original export", original_all),
            ("January re-export", reexport_all),
        ]:
            outside_november = dataframe.filter(
                (F.to_date("order_ts") < november_start)
                | (F.to_date("order_ts") >= december_start)
                | F.to_date("order_ts").isNull()
            )

            log_sample(
                logger,
                f"{name}: timestamps outside November 2025",
                outside_november.select(
                    "order_id",
                    "line_no",
                    "order_ts",
                    "exported_at",
                ),
            )

        original_groups = key_groups(
            original_all,
            keys,
            fields,
        ).persist(StorageLevel.DISK_ONLY)

        reexport_groups = key_groups(
            reexport_all,
            keys,
            fields,
        ).persist(StorageLevel.DISK_ONLY)

        log_key_group_summary(
            logger,
            "Original export order-line keys",
            original_groups,
        )

        log_key_group_summary(
            logger,
            "January re-export order-line keys",
            reexport_groups,
        )

        log_key_coverage(
            logger,
            "Original export key completeness",
            original_groups,
            keys,
        )

        log_key_coverage(
            logger,
            "January re-export key completeness",
            reexport_groups,
            keys,
        )

        original_unique = unique_key_rows(
            original_groups,
            keys,
        )

        reexport_unique = unique_key_rows(
            reexport_groups,
            keys,
        )

        original_only = original_unique.join(
            reexport_unique.select(*keys),
            keys,
            "left_anti",
        )

        reexport_only = reexport_unique.join(
            original_unique.select(*keys),
            keys,
            "left_anti",
        )

        comparison = (
            original_unique.alias("l")
            .join(
                reexport_unique.alias("r"),
                keys,
                "inner",
            )
        )

        changed_conditions = {
            field: ~F.col(f"l.{field}").eqNullSafe(
                F.col(f"r.{field}")
            )
            for field in fields
        }

        other_fields = [
            field for field in fields if field != "status"
        ]

        any_changed = F.lit(False)
        other_changed = F.lit(False)

        for condition in changed_conditions.values():
            any_changed = any_changed | condition

        for field in other_fields:
            other_changed = (
                other_changed | changed_conditions[field]
            )

        status_only = (
            changed_conditions["status"] & ~other_changed
        )

        log_summary(
            logger,
            "Order re-export comparison",
            comparison.agg(
                F.count("*").alias(
                    "matched_unique_order_line_pairs"
                ),
                F.count(
                    F.when(~any_changed, 1)
                ).alias("unchanged_lines"),
                F.count(
                    F.when(status_only, 1)
                ).alias("status_only_changes"),
                F.count(
                    F.when(other_changed, 1)
                ).alias("changes_outside_status"),
                *[
                    F.count(
                        F.when(condition, 1)
                    ).alias(f"{field}_changed")
                    for field, condition
                    in changed_conditions.items()
                ],
            ),
        )

        log_sample(
            logger,
            "Original export keys without a re-export match",
            original_only,
        )

        log_sample(
            logger,
            "Re-export keys without an original match",
            reexport_only,
        )

        log_sample(
            logger,
            "Status-only changes",
            comparison.filter(status_only).select(
                F.col("l.order_id").alias("order_id"),
                F.col("l.line_no").alias("line_no"),
                F.col("l.status").alias("original_status"),
                F.col("r.status").alias("reexport_status"),
            ),
        )

        log_sample(
            logger,
            "Changes outside status",
            comparison.filter(other_changed).select(
                *[
                    F.col(f"l.{field}").alias(
                        f"original_{field}"
                    )
                    for field in other_fields
                ],
                *[
                    F.col(f"r.{field}").alias(
                        f"reexport_{field}"
                    )
                    for field in other_fields
                ],
            ),
        )

    finally:
        if reexport_groups is not None:
            reexport_groups.unpersist(blocking=True)

        if original_groups is not None:
            original_groups.unpersist(blocking=True)


def investigate_finance(logger, finance, orders):
    logger.info("\n========== FINANCE CORRECTION INVESTIGATION ==========")

    finance_amounts = (
        finance
        .withColumn(
            "amount_ghs",
            F.expr(
                "try_cast(correct_discount_ghs AS DECIMAL(12,2))"
            ),
        )
        .withColumn(
            "line_no_key",
            F.col("line_no").cast("string"),
        )
    )

    log_sample(
        logger,
        "Finance rows with invalid or unparseable amounts",
        finance_amounts.filter(F.col("amount_ghs").isNull()),
    )

    finance_keys = None
    order_keys = None

    try:
        finance_keys = (
            finance_amounts
            .groupBy("order_id", "line_no_key")
            .agg(
                F.count("*").alias("correction_rows"),
                F.countDistinct(
                    F.struct(
                        "correct_discount_ghs",
                        "reason",
                        "raised_on",
                    )
                ).alias("correction_versions"),
                F.collect_set("reason").alias("reasons"),
            )
            .persist(StorageLevel.DISK_ONLY)
        )

        log_sample(
            logger,
            "Repeated Finance correction keys",
            finance_keys.filter(
                F.col("correction_rows") > 1
            ),
        )

        repeated_payloads = (
            finance_amounts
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

        log_sample(
            logger,
            "Repeated identical Finance correction payloads",
            repeated_payloads,
        )

        # Restrict the order scan to keys in Finance corrections.
        relevant_orders = (
            orders
            .withColumn(
                "line_no_key",
                F.col("line_no").cast("string"),
            )
            .join(
                finance_keys.select(
                    "order_id",
                    "line_no_key",
                ),
                ["order_id", "line_no_key"],
                "left_semi",
            )
        )

        order_keys = (
            relevant_orders
            .groupBy("order_id", "line_no_key")
            .agg(
                F.count("*").alias("order_rows"),
                F.countDistinct(
                    F.struct(
                        "customer_id",
                        "product_id",
                        "quantity",
                        "unit_price_ghs",
                        "discount_ghs",
                        "promo_code",
                        "order_ts",
                        "channel",
                        "city",
                        "status",
                    )
                ).alias("order_versions"),
            )
            .persist(StorageLevel.DISK_ONLY)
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

        log_summary(
            logger,
            "Finance correction reconciliation",
            finance_keys.agg(
                F.count("*").alias("distinct_correction_keys")
            ).crossJoin(
                matched.agg(
                    F.count("*").alias("matched_distinct_keys")
                )
            ).crossJoin(
                unmatched.agg(
                    F.count("*").alias("unmatched_distinct_keys")
                )
            ).crossJoin(
                finance_amounts.agg(
                    F.count("*").alias("correction_rows"),
                    F.sum(
                        F.when(
                            F.col("amount_ghs").isNull(),
                            1,
                        ).otherwise(0)
                    ).alias("invalid_amount_rows"),
                )
            ),
        )

        log_sample(
            logger,
            "Finance keys matched to platform orders",
            matched,
        )

        log_sample(
            logger,
            "Finance keys without a platform order match",
            unmatched,
        )

        log_summary(
            logger,
            "Finance correction amounts and reasons",
            finance_amounts.groupBy("reason").agg(
                F.count("*").alias("rows"),
                F.min("amount_ghs").alias("minimum_amount"),
                F.max("amount_ghs").alias("maximum_amount"),
                F.sum("amount_ghs").alias("total_amount_ghs"),
                F.sum(
                    F.when(
                        F.col("amount_ghs").isNull(),
                        1,
                    ).otherwise(0)
                ).alias("invalid_amount_rows"),
            ),
        )

    finally:
        if order_keys is not None:
            order_keys.unpersist(blocking=True)

        if finance_keys is not None:
            finance_keys.unpersist(blocking=True)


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
            F.to_timestamp(
                "starts_at_local",
                "yyyy-MM-dd HH:mm",
            ),
        )
        .withColumn(
            "end_time",
            F.to_timestamp(
                "ends_at_local",
                "yyyy-MM-dd HH:mm",
            ),
        )
    )

    invalid = parsed.filter(
        F.col("hero_id").isNull()
        | F.col("start_time").isNull()
        | F.col("end_time").isNull()
        | (F.col("start_time") >= F.col("end_time"))
    )

    log_sample(
        logger,
        "Invalid promotion IDs or time windows",
        invalid,
    )

    unmatched = (
        parsed.filter(F.col("hero_id").isNotNull())
        .join(
            products.select("product_id"),
            F.col("hero_id") == F.col("product_id"),
            "left_anti",
        )
    )

    log_sample(
        logger,
        "Promotion hero products missing from products",
        unmatched,
    )

    valid = parsed.filter(
        F.col("start_time").isNotNull()
        & F.col("end_time").isNotNull()
        & (F.col("start_time") < F.col("end_time"))
    )

    first = valid.alias("a")
    second = valid.alias("b")

    overlaps = first.join(
        second,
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

    log_sample(
        logger,
        "Overlapping promotion windows",
        overlaps,
    )


def investigate_clickstream_orders(
    logger,
    events,
    own_orders,
    other_orders,
    name,
):
    logger.info(
        f"\n========== {name.upper()} CLICKSTREAM ORDER REFERENCES =========="
    )

    own_ids = (
        own_orders
        .filter(F.col("order_id").isNotNull())
        .select("order_id")
        .distinct()
        .withColumn("_in_own", F.lit(1))
    )

    other_ids = (
        other_orders
        .filter(F.col("order_id").isNotNull())
        .select("order_id")
        .distinct()
        .withColumn("_in_other", F.lit(1))
    )

    order_lookup = own_ids.join(
        other_ids,
        "order_id",
        "full_outer",
    )

    event_rows = events.filter(
        F.col("order_id").isNotNull()
        & (F.trim(F.col("order_id")) != "")
    )

    classified = (
        event_rows
        .join(order_lookup, "order_id", "left")
        .withColumn(
            "reference_status",
            F.when(
                F.col("_in_own").isNotNull()
                & F.col("_in_other").isNotNull(),
                "found_in_both_order_datasets",
            )
            .when(
                F.col("_in_own").isNotNull(),
                "found_in_own_orders",
            )
            .when(
                F.col("_in_other").isNotNull(),
                "found_in_other_orders",
            )
            .otherwise("not_found_in_either_order_dataset"),
        )
    )

    log_summary(
        logger,
        f"{name}: clickstream order reference summary",
        classified.groupBy(
            "reference_status",
            "event_type",
        ).agg(
            F.count("*").alias("event_rows"),
            F.countDistinct("order_id").alias("distinct_order_ids"),
            F.min("event_ts").alias("first_event"),
            F.max("event_ts").alias("last_event"),
        ),
    )

    log_sample(
        logger,
        f"{name}: order references not found in either dataset",
        classified.filter(
            F.col("reference_status")
            == "not_found_in_either_order_dataset"
        ).select(
            "event_id",
            "order_id",
            "event_type",
            "event_ts",
            "source_file",
        ),
    )


def investigate_order_values(logger, orders, name):
    logger.info(
        f"\n========== {name.upper()} NUMERIC INVESTIGATION =========="
    )

    checked = orders.withColumn(
        "extended_value_ghs",
        F.col("quantity") * F.col("unit_price_ghs"),
    )

    zero_price = F.col("unit_price_ghs") == 0

    freegift = F.coalesce(
        F.col("promo_code") == "FREEGIFT",
        F.lit(False),
    )

    negative_price = F.col("unit_price_ghs") < 0
    negative_discount = F.col("discount_ghs") < 0
    nonpositive_quantity = F.col("quantity") <= 0

    discount_above_unit = (
        F.col("discount_ghs") > F.col("unit_price_ghs")
    )

    discount_within_extended = (
        F.col("discount_ghs") <= F.col("extended_value_ghs")
    )

    discount_above_extended = (
        F.col("discount_ghs") > F.col("extended_value_ghs")
    )

    log_summary(
        logger,
        f"{name}: numeric investigation summary",
        checked.agg(
            F.count("*").alias("total_order_lines"),
            F.count(
                F.when(zero_price & freegift, 1)
            ).alias("zero_price_freegift_lines"),
            F.count(
                F.when(zero_price & ~freegift, 1)
            ).alias("zero_price_not_marked_freegift"),
            F.count(
                F.when(negative_price, 1)
            ).alias("negative_unit_prices"),
            F.count(
                F.when(negative_discount, 1)
            ).alias("negative_discounts"),
            F.count(
                F.when(nonpositive_quantity, 1)
            ).alias("nonpositive_quantities"),
            F.count(
                F.when(F.col("quantity") == 200, 1)
            ).alias("quantity_200_lines"),
            F.count(
                F.when(F.col("quantity") > 200, 1)
            ).alias("quantity_above_200_lines"),
            F.count(
                F.when(
                    discount_above_unit & discount_within_extended,
                    1,
                )
            ).alias(
                "discount_above_unit_price_but_within_line_value"
            ),
            F.count(
                F.when(discount_above_extended, 1)
            ).alias("discount_above_extended_line_value"),
        ),
    )

    suspicious = checked.filter(
        (zero_price & ~freegift)
        | discount_above_unit
        | discount_above_extended
        | negative_price
        | negative_discount
        | nonpositive_quantity
    )

    log_sample(
        logger,
        f"{name}: combined suspicious order-line sample",
        suspicious.select(
            "order_id",
            "line_no",
            "product_id",
            "quantity",
            "unit_price_ghs",
            "extended_value_ghs",
            "discount_ghs",
            "promo_code",
            "channel",
            "source_file",
        ),
        limit=30,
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

            logger.info(f"DATA_ROOT={data_root}")
            logger.info(
                "SPARK_SESSION_TIMEZONE="
                f"{spark.conf.get('spark.sql.session.timeZone')}"
            )
            logger.info("JOB 02 DEEPER INVESTIGATIONS STARTED")
            logger.info(
                "Read-only. Raw source data is not changed or written."
            )
            logger.info(
                "Reusable intermediate results use DISK_ONLY persistence "
                "and are explicitly released after each investigation."
            )

            sources = read_all_sources(spark, data_root)

            with timed_section(logger, "Platform clickstream resends"):
                investigate_resends(
                    logger,
                    sources["platform_clickstream"],
                )

            with timed_section(logger, "Platform order re-exports"):
                investigate_reexports(
                    logger,
                    sources["platform_orders"],
                )

            with timed_section(logger, "Finance corrections"):
                investigate_finance(
                    logger,
                    sources["finance_corrections"],
                    sources["platform_orders"],
                )

            with timed_section(logger, "Promotion checks"):
                investigate_promotions(
                    logger,
                    sources["promotions"],
                    sources["products"],
                )

            with timed_section(
                logger,
                "Legacy clickstream order references",
            ):
                investigate_clickstream_orders(
                    logger,
                    sources["legacy_clickstream"],
                    sources["legacy_orders"],
                    sources["platform_orders"],
                    "Legacy",
                )

            with timed_section(
                logger,
                "Platform clickstream order references",
            ):
                investigate_clickstream_orders(
                    logger,
                    sources["platform_clickstream"],
                    sources["platform_orders"],
                    sources["legacy_orders"],
                    "Platform",
                )

            with timed_section(logger, "Legacy order numeric checks"):
                investigate_order_values(
                    logger,
                    sources["legacy_orders"],
                    "Legacy orders",
                )

            with timed_section(logger, "Platform order numeric checks"):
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
