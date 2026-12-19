
#!/usr/bin/env python3
"""Read-only profiling of the generated Kloud Kart 05A source data."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

# Add the work directory so Python can locate the shared common package.
WORK_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORK_DIR))

from common.spark_results import bounded_rows

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, functions as F

from common import config
from common.run_logging import run_log
from common.source_readers import read_all_sources
from common.spark_session import (
    build_spark_session,
    stop_spark_session,
)


DATASET_NAMES = [
    "legacy_clickstream",
    "platform_clickstream",
    "legacy_orders",
    "platform_orders",
    "products",
    "promotions",
    "finance_corrections",
]

KEY_COLUMNS = {
    "legacy_clickstream": ["event_id"],
    "platform_clickstream": ["event_id"],
    "legacy_orders": ["order_id", "line_no"],
    "platform_orders": ["order_id", "line_no"],
    "products": ["product_id"],
}

TIMESTAMP_COLUMNS = {
    "legacy_clickstream": ["event_ts"],
    "platform_clickstream": ["event_ts"],
    "legacy_orders": ["order_ts", "exported_at"],
    "platform_orders": ["order_ts", "exported_at"],
}

CATEGORY_COLUMNS = {
    "legacy_clickstream": [
        "event_type", "device", "city", "referrer"
    ],
    "platform_clickstream": [
        "event_type", "device", "city", "referrer", "app_version"
    ],
    "legacy_orders": [
        "promo_code", "channel", "city", "status"
    ],
    "platform_orders": [
        "promo_code", "channel", "city", "status"
    ],
    "products": [
        "category", "subcategory", "brand"
    ],
    "promotions": [
        "promo_code", "promo_name", "category"
    ],
    "finance_corrections": [
        "reason"
    ],
}

# Numeric source columns. Identifiers are deliberately excluded.
NUMERIC_COLUMNS = {
    "legacy_clickstream": [
        "price_ghs"
    ],
    "platform_clickstream": [
        "price_pesewas"
    ],
    "legacy_orders": [
        "quantity", "unit_price_ghs", "discount_ghs"
    ],
    "platform_orders": [
        "quantity", "unit_price_ghs", "discount_ghs"
    ],
    "products": [
        "list_price_ghs"
    ],
}

# These fields are stored as strings in their supplied schemas,
# but contain numeric values that we want to profile.
NUMERIC_STRING_COLUMNS = {
    "promotions": [
        "discount_pct"
    ],
    "finance_corrections": [
        "correct_discount_ghs"
    ],
}


def parse_args():
    parser = argparse.ArgumentParser(
        description="Profile source data without modifying it."
    )
    parser.add_argument(
        "data_root",
        nargs="?",
        default=str(config.DATA_DIR),
        help="Root directory containing generated source exports.",
    )
    return parser.parse_args()


def report(logger, message=""):
    """Print a report line and save it to the run log."""
    print(message)
    logger.info(message)


def existing_columns(df: DataFrame, requested_columns: list[str]):
    """Return requested columns that exist in a DataFrame."""
    return [
        column
        for column in requested_columns
        if column in df.columns
    ]


def profile_inventory(df: DataFrame, name: str, logger):
    report(logger, f"\n## {name}: inventory")

    if "source_file" not in df.columns:
        report(logger, f"- Total rows: {df.count():,}")
        report(logger, "- Source-file information unavailable.")
        return

    files = df.groupBy("source_file").count().cache()
    try:
        summary = files.agg(
            F.sum("count").alias("rows"),
            F.count("*").alias("files"),
            F.min("count").alias("minimum"),
            F.expr("percentile_approx(count, 0.5)").alias("median"),
            F.max("count").alias("maximum"),
        ).first()

        report(logger, f"- Total rows: {summary['rows'] or 0:,}")
        report(logger, f"- Files represented: {summary['files']:,}")
        if not summary["files"]:
            return

        report(
            logger,
            "- Rows per file (min / median / max): "
            f"{summary['minimum']:,} / "
            f"{summary['median']:,} / "
            f"{summary['maximum']:,}",
        )

        report(logger, "- Five largest files:")

        for row in files.orderBy(
            F.desc("count")
        ).take(5):
            report(
                logger,
                f"  - {row['count']:,} rows: {row['source_file']}",
            )
    finally:
        files.unpersist()


def profile_missing_values(df: DataFrame, name: str, logger):
    report(logger, f"\n## {name}: missing values")

    expressions = []

    for column_name, data_type in df.dtypes:
        column = F.col(column_name)

        if data_type == "string":
            missing = (
                column.isNull()
                | (F.trim(column) == "")
            )
        else:
            missing = column.isNull()

        expressions.append(
            F.sum(
                F.when(missing, 1).otherwise(0)
            ).alias(column_name)
        )

    if not expressions:
        report(logger, "- No columns available.")
        return

    result = df.agg(*expressions).first()

    found_missing = False

    for column_name in df.columns:
        count = result[column_name] or 0

        if count > 0:
            found_missing = True
            report(
                logger,
                f"- {column_name}: {count:,}",
            )

    if not found_missing:
        report(logger, "- No null or blank values found.")


def profile_categories(df: DataFrame, name: str, logger):
    columns = existing_columns(
        df,
        CATEGORY_COLUMNS.get(name, []),
    )

    if not columns:
        return

    report(logger, f"\n## {name}: category values")

    for column_name in columns:
        report(logger, f"- {column_name}:")

        values = (
            df.groupBy(column_name)
            .count()
            .orderBy(
                F.desc("count"),
                F.asc_nulls_last(column_name),
            ).take(30)
        )

        for row in values:
            value = row[column_name]

            if value is None:
                value = "<NULL>"

            report(
                logger,
                f"  - {value!r}: {row['count']:,}",
            )


def profile_numeric_values(
    df: DataFrame,
    name: str,
    logger,
):
    numeric_columns = existing_columns(
        df,
        NUMERIC_COLUMNS.get(name, []),
    )

    string_numeric_columns = existing_columns(
        df,
        NUMERIC_STRING_COLUMNS.get(name, []),
    )

    if not numeric_columns and not string_numeric_columns:
        return

    report(logger, f"\n## {name}: numeric ranges")

    expressions = []

    for column_name in numeric_columns:
        # Keep the source numeric type.
        # This preserves decimal precision for financial values.
        numeric = F.col(column_name)

        expressions.extend([
            F.min(numeric).alias(f"{column_name}_min"),
            F.percentile_approx(
                numeric, 0.5
            ).alias(f"{column_name}_median"),
            F.max(numeric).alias(f"{column_name}_max"),
        ])

    for column_name in string_numeric_columns:
        # The supplied schema stores these values as strings.
        # try_cast is used only for this profiling calculation.
        numeric = F.expr(
            f"try_cast(`{column_name}` AS DECIMAL(12,2))"
        )

        expressions.extend([
            F.min(numeric).alias(f"{column_name}_min"),
            F.percentile_approx(
                numeric, 0.5
            ).alias(f"{column_name}_median"),
            F.max(numeric).alias(f"{column_name}_max"),
            F.sum(
                F.when(
                    F.col(column_name).isNotNull()
                    & (F.trim(F.col(column_name)) != "")
                    & numeric.isNull(),
                    1,
                ).otherwise(0)
            ).alias(f"{column_name}_unparseable"),
        ])

    result = df.agg(*expressions).first()

    for column_name in numeric_columns + string_numeric_columns:
        report(
            logger,
            f"- {column_name}: "
            f"min={result[f'{column_name}_min']}, "
            f"median={result[f'{column_name}_median']}, "
            f"max={result[f'{column_name}_max']}",
        )

        if column_name in string_numeric_columns:
            report(
                logger,
                "  - Non-blank values not parsed as numbers: "
                f"{result[f'{column_name}_unparseable'] or 0:,}",
            )


def profile_repeated_keys(
    df: DataFrame,
    name: str,
    logger,
):
    keys = KEY_COLUMNS.get(name)

    if not keys:
        return

    if not all(key in df.columns for key in keys):
        return

    report(logger, f"\n## {name}: repeated keys")

    repeated = (
        df.groupBy(*keys)
        .agg(
            F.count(F.lit(1)).alias("record_count")
        )
        .filter(F.col("record_count") > 1)
    )

    repeated.persist(StorageLevel.DISK_ONLY)
    try:
        # Calculate both totals in one aggregation.
        repeated_summary = repeated.agg(
            F.count(F.lit(1)).alias("groups"),
            F.sum("record_count").alias("rows"),
        ).first()

        repeated_groups = repeated_summary["groups"] or 0
        rows_in_groups = repeated_summary["rows"] or 0

        report(
            logger,
            f"- Repeated key groups: {repeated_groups:,}",
        )

        report(
            logger,
            f"- Rows belonging to repeated groups: "
            f"{rows_in_groups:,}",
        )

        if repeated_groups == 0:
            return

        report(logger, "- Example repeated keys:")

        for row in repeated.orderBy(
            F.desc("record_count")
        ).take(10):

            key_description = ", ".join(
                f"{key}={row[key]!r}"
                for key in keys
            )

            report(
                logger,
                f"  - {key_description}; "
                f"rows={row['record_count']:,}",
            )

        # source_file is provenance, not business-row content.
        # Exclude it when comparing repeated-key payloads.
        payload_columns = [
            column
            for column in df.columns
            if column not in keys and column != "source_file"
        ]

        if not payload_columns:
            return

        # Use null-safe equality so repeated groups with null key
        # values are not lost during the join.
        source = df.alias("source")
        repeated_keys = repeated.select(*keys).alias("repeated_keys")

        join_condition = None

        for key in keys:
            condition = F.col(f"source.{key}").eqNullSafe(
                F.col(f"repeated_keys.{key}")
            )

            if join_condition is None:
                join_condition = condition
            else:
                join_condition = join_condition & condition

        repeated_rows = (
            source.join(
                repeated_keys,
                on=join_condition,
                how="inner",
            )
            .select("source.*")
        )

        repeated_records = (
            repeated_rows
            .select(*keys, *payload_columns)
            .dropDuplicates()
        )

        variants = (
            repeated_records
            .groupBy(*keys)
            .agg(
                F.count(F.lit(1)).alias("versions")
            )
        )

        summary = variants.agg(
            F.sum(
                F.when(
                    F.col("versions") == 1, 1
                ).otherwise(0)
            ).alias("one_version"),
            F.sum(
                F.when(
                    F.col("versions") > 1, 1
                ).otherwise(0)
            ).alias("multiple_versions"),
        ).first()

        report(
            logger,
            "- Repeated-key groups with one distinct "
            "business-payload version: "
            f"{summary['one_version'] or 0:,}",
        )

        report(
            logger,
            "- Repeated-key groups with differing "
            "business-payload versions: "
            f"{summary['multiple_versions'] or 0:,}",
        )
    finally:
        repeated.unpersist()


def profile_timestamps(
    df: DataFrame,
    name: str,
    logger,
):
    columns = existing_columns(
        df,
        TIMESTAMP_COLUMNS.get(name, []),
    )

    if not columns:
        return

    report(logger, f"\n## {name}: timestamp ranges")

    for column_name in columns:
        result = df.agg(
            F.min(column_name).alias("earliest"),
            F.max(column_name).alias("latest"),
            F.count(column_name).alias("non_null"),
            F.count(F.lit(1)).alias("total"),
        ).first()

        report(
            logger,
            f"- {column_name}: "
            f"earliest={result['earliest']}, "
            f"latest={result['latest']}, "
            f"non-null={result['non_null']:,}/"
            f"{result['total']:,}",
        )


def profile_monthly_counts(
    df: DataFrame,
    name: str,
    timestamp_column: str,
    logger,
):
    if timestamp_column not in df.columns:
        return

    report(
        logger,
        f"\n## {name}: monthly counts by {timestamp_column}",
    )

    monthly = (
        df.filter(F.col(timestamp_column).isNotNull())
        .groupBy(
            F.date_format(
                F.col(timestamp_column),
                "yyyy-MM",
            ).alias("month")
        )
        .count()
        .orderBy("month")
    )

    for row in bounded_rows(monthly, 64):
        report(
            logger,
            f"- {row['month']}: {row['count']:,}",
        )


def profile_clickstream_partitions(
    df: DataFrame,
    name: str,
    logger,
):
    """Compare clickstream event dates with their arrival partitions."""

    if "source_file" not in df.columns or "event_ts" not in df.columns:
        return

    if name == "legacy_clickstream":
        partition_value = F.concat(
            F.regexp_extract(
                "source_file",
                r"year=(\d{4})/month=(\d{2})",
                1,
            ),
            F.lit("-"),
            F.regexp_extract(
                "source_file",
                r"year=(\d{4})/month=(\d{2})",
                2,
            ),
        )

        event_value = F.date_format(
            F.col("event_ts"),
            "yyyy-MM",
        )

        comparison = "month"

    elif name == "platform_clickstream":
        partition_value = F.regexp_extract(
            "source_file",
            r"ingest_date=(\d{4}-\d{2}-\d{2})",
            1,
        )

        event_value = F.date_format(
            F.col("event_ts"),
            "yyyy-MM-dd",
        )

        comparison = "date"

    else:
        return

    report(
        logger,
        f"\n## {name}: partition and event-time comparison",
    )

    partitioned = (
        df.withColumn(
            "partition_value",
            partition_value,
        )
        .withColumn(
            "event_value",
            event_value,
        )
    )

    summary = partitioned.agg(
        F.count(F.lit(1)).alias("total_rows"),
        F.sum(
            F.when(
                F.col("partition_value") == "",
                1,
            ).otherwise(0)
        ).alias("unrecognised_partition_rows"),
        F.sum(
            F.when(
                F.col("event_ts").isNull(),
                1,
            ).otherwise(0)
        ).alias("missing_event_timestamps"),
        F.sum(
            F.when(
                (F.col("partition_value") != "")
                & F.col("event_ts").isNotNull()
                & (F.col("partition_value") != F.col("event_value")),
                1,
            ).otherwise(0)
        ).alias("partition_event_mismatches"),
    ).first()

    report(
        logger,
        f"- Total rows: {summary['total_rows']:,}",
    )

    report(
        logger,
        "- Rows without a recognised partition value: "
        f"{summary['unrecognised_partition_rows'] or 0:,}",
    )

    report(
        logger,
        "- Rows with missing event timestamps: "
        f"{summary['missing_event_timestamps'] or 0:,}",
    )

    report(
        logger,
        f"- Rows where partition {comparison} differs from "
        f"event {comparison}: "
        f"{summary['partition_event_mismatches'] or 0:,}",
    )

    report(logger, "- Rows by source partition:")

    partition_counts = (
        partitioned
        .filter(F.col("partition_value") != "")
        .groupBy("partition_value")
        .count()
        .orderBy("partition_value")
    )

    for row in bounded_rows(partition_counts, 1024):
        report(
            logger,
            f"  - {row['partition_value']}: {row['count']:,}",
        )


def profile_finance_corrections(
    df: DataFrame,
    logger,
):
    report(logger, "\n## Finance corrections")

    for column_name in existing_columns(
        df,
        [
            "reason",
            "raised_on",
            "correct_discount_ghs",
        ],
    ):
        report(logger, f"- {column_name}:")

        values = (
            df.groupBy(column_name)
            .count()
            .orderBy(F.desc("count")).take(30)
        )

        for row in values:
            report(
                logger,
                f"  - {row[column_name]!r}: "
                f"{row['count']:,}",
            )

    if not {"order_id", "line_no"}.issubset(df.columns):
        return

    repeated = (
        df.groupBy("order_id", "line_no")
        .agg(
            F.count(F.lit(1)).alias("rows"),
            F.countDistinct(
                "correct_discount_ghs"
            ).alias("amount_versions"),
            F.countDistinct(
                "reason"
            ).alias("reason_versions"),
        )
        .filter(F.col("rows") > 1)
    )

    summary = repeated.agg(
        F.count("*").alias("groups"),
        F.count_if(
            (F.col("amount_versions") > 1) | (F.col("reason_versions") > 1)
        ).alias("conflicts"),
    ).first()
    report(logger, f"- Repeated correction order-line keys: {summary['groups']:,}")
    report(logger, f"- Repeated keys with differing amounts or reasons: {summary['conflicts']:,}")


def profile_promotions(
    df: DataFrame,
    logger,
):
    report(logger, "\n## Promotions calendar")

    columns = [
        "promo_code",
        "promo_name",
        "category",
        "hero_product_id",
        "discount_pct",
        "starts_at_local",
        "ends_at_local",
    ]

    for column_name in existing_columns(df, columns):
        distinct_values = (
            df.select(column_name)
            .distinct()
            .count()
        )

        report(
            logger,
            f"- {column_name}: "
            f"{distinct_values:,} distinct values",
        )

    if "promo_code" in df.columns:
        repeated_codes = (
            df.groupBy("promo_code")
            .count()
            .filter(F.col("count") > 1)
        )

        report(
            logger,
            "- Promotion codes appearing on multiple rows: "
            f"{repeated_codes.count():,}",
        )


def profile_relationships(
    datasets: dict[str, DataFrame],
    logger,
):
    report(logger, "\n## Cross-source relationships")

    # Check product references separately in each source dataset.
    products = datasets.get("products")

    if products is not None:
        product_ids = (
            products.select("product_id")
            .filter(F.col("product_id").isNotNull())
            .dropDuplicates()
        )

        source_names = [
            "legacy_clickstream",
            "platform_clickstream",
            "legacy_orders",
            "platform_orders",
        ]

        for name in source_names:
            df = datasets.get(name)

            if df is None or "product_id" not in df.columns:
                continue

            unmatched = (
                df.filter(F.col("product_id").isNotNull())
                .join(
                    product_ids,
                    on="product_id",
                    how="left_anti",
                )
                .count()
            )

            report(
                logger,
                f"- {name}: non-null product IDs without "
                f"a product reference: {unmatched:,}",
            )

    # Compare Finance corrections with each order export separately.
    # Do not union or combine the legacy and platform order datasets.
    corrections = datasets.get("finance_corrections")

    if corrections is None:
        return

    if not {"order_id", "line_no"}.issubset(corrections.columns):
        return

    correction_keys = corrections.select(
        "order_id",
        "line_no",
    )

    grouped_keys = correction_keys.groupBy("order_id", "line_no").count()

    for name in ["legacy_orders", "platform_orders"]:
        orders = datasets.get(name)

        if orders is None:
            continue

        if not {"order_id", "line_no"}.issubset(orders.columns):
            continue

        # Compare using a temporary string representation.
        # The original order and correction schemas are unchanged.
        order_keys = orders.select(
            "order_id",
            F.col("line_no").cast("string").alias("line_no"),
        ).dropDuplicates()

        matching = grouped_keys.join(
            order_keys.withColumn("found", F.lit(True)),
            ["order_id", "line_no"],
            "left",
        )
        found = F.col("found").isNotNull()
        totals = matching.agg(
            F.sum(F.when(found, F.col("count")).otherwise(0)).alias("matched_records"),
            F.sum(F.when(~found, F.col("count")).otherwise(0)).alias("unmatched_records"),
            F.count_if(found).alias("matched_keys"),
            F.count_if(~found).alias("unmatched_keys"),
        ).first()

        report(
            logger,
            f"- {name}: Finance correction records matching "
            f"order lines: {totals['matched_records'] or 0:,}",
        )

        report(
            logger,
            f"- {name}: distinct Finance correction keys matching "
            f"order lines: {totals['matched_keys'] or 0:,}",
        )

        report(
            logger,
            f"- {name}: Finance correction records without "
            f"a matching order line: {totals['unmatched_records'] or 0:,}",
        )

        report(
            logger,
            f"- {name}: distinct Finance correction keys without "
            f"a matching order line: {totals['unmatched_keys'] or 0:,}",
        )


def main():
    args = parse_args()
    data_root = str(Path(args.data_root).resolve())

    spark: SparkSession | None = None

    with run_log(
        "01_profile_source_data",
        log_folder=config.LOG_DIR,
        data_root=data_root,
    ) as logger:

        try:
            report(logger, "# Job 01: source data profile")
            report(logger, f"- Data root: {data_root}")
            report(logger, "- Operation: read-only profiling")
            report(logger, "- Source datasets remain separate.")
            report(logger, "- No source data is modified or written.")

            spark = build_spark_session(
                "KK_05A_Job_01_Profile_Source_Data"
            )

            datasets = read_all_sources(
                spark,
                data_root,
            )

            for name in DATASET_NAMES:
                df = datasets.get(name)

                if df is None:
                    report(
                        logger,
                        f"\n## {name}: not present in this export",
                    )
                    continue

                df.persist(StorageLevel.DISK_ONLY)
                try:
                    profile_inventory(df, name, logger)
                    profile_missing_values(df, name, logger)
                    profile_categories(df, name, logger)
                    profile_numeric_values(df, name, logger)
                    profile_repeated_keys(df, name, logger)
                    profile_timestamps(df, name, logger)

                    if name in [
                        "legacy_clickstream",
                        "platform_clickstream",
                    ]:
                        profile_monthly_counts(
                            df,
                            name,
                            "event_ts",
                            logger,
                        )

                        profile_clickstream_partitions(
                            df,
                            name,
                            logger,
                        )

                    if name in [
                        "legacy_orders",
                        "platform_orders",
                    ]:
                        profile_monthly_counts(
                            df,
                            name,
                            "order_ts",
                            logger,
                        )

                        profile_monthly_counts(
                            df,
                            name,
                            "exported_at",
                            logger,
                        )

                    if name == "finance_corrections":
                        profile_finance_corrections(
                            df,
                            logger,
                        )

                    if name == "promotions":
                        profile_promotions(
                            df,
                            logger,
                        )
                finally:
                    df.unpersist(blocking=True)

            profile_relationships(
                datasets,
                logger,
            )

            report(logger, "\n## Interpretation limits")

            report(
                logger,
                "- Repeated keys are not automatically erroneous duplicates.",
            )

            report(
                logger,
                "- Repeated-key comparisons exclude source_file, "
                "which is provenance rather than business payload.",
            )

            report(
                logger,
                "- Repeated-key comparisons use null-safe key matching.",
            )

            report(
                logger,
                "- Different business payloads sharing a key need "
                "source/version investigation before choosing a record.",
            )

            report(
                logger,
                "- Clickstream partition dates represent source-file "
                "partitioning; they are not automatically event dates.",
            )

            report(
                logger,
                "- Missing export dates do not prove that no business "
                "activity occurred on those dates.",
            )

            report(
                logger,
                "- Promotion overlap is descriptive, not proof of "
                "promotion effectiveness or causation.",
            )

            report(
                logger,
                "- Finance corrections are profiled only. "
                "This job does not apply them.",
            )

            report(logger, "\nJOB 01 PROFILING STEPS COMPLETED")

        finally:
            if spark is not None:
                stop_spark_session(spark)


if __name__ == "__main__":
    main()
