
"""Validate the generated full-history source datasets.

This job validates raw source data only.
It does not transform, standardise, deduplicate or write source records.
"""

import sys
from pathlib import Path

from pyspark.sql import functions as F

WORK_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORK_DIR))

from common.config import DATA_DIR
from common.source_readers import read_all_sources
from common.validation import (
    count_nulls,
    duplicate_key_summary,
    validate_unique_keys,
)
from common.run_logging import run_log
from common.spark_session import (
    build_spark_session,
    stop_spark_session,
)


HISTORY_START = "2024-10-01"
HISTORY_END_EXCLUSIVE = "2026-10-01"

EXPECTED_DATASETS = {
    "legacy_clickstream",
    "platform_clickstream",
    "legacy_orders",
    "platform_orders",
    "products",
    "promotions",
    "finance_corrections",
}

REQUIRED_COLUMNS = {
    "legacy_clickstream": [
        "event_id", "event_ts", "event_type",
    ],
    "platform_clickstream": [
        "event_id", "event_ts", "event_type",
    ],
    "legacy_orders": [
        "order_id", "line_no", "product_id",
        "quantity", "unit_price_ghs", "discount_ghs",
        "order_ts",
    ],
    "platform_orders": [
        "order_id", "line_no", "product_id",
        "quantity", "unit_price_ghs", "discount_ghs",
        "order_ts",
    ],
    "products": [
        "product_id", "product_name", "list_price_ghs",
    ],
    "promotions": [
        "promo_code", "hero_product_id", "discount_pct",
        "starts_at_local", "ends_at_local",
    ],
    "finance_corrections": [
        "order_id", "line_no", "correct_discount_ghs",
        "reason", "raised_on",
    ],
}

NULL_CHECKS = {
    "legacy_clickstream": [
        "event_id", "event_ts", "event_type",
        "customer_id", "product_id", "order_id",
    ],
    "platform_clickstream": [
        "event_id", "event_ts", "event_type",
        "customer_id", "product_id", "order_id",
        "app_version",
    ],
    "legacy_orders": [
        "order_id", "line_no", "customer_id",
        "product_id", "quantity", "unit_price_ghs",
        "discount_ghs", "order_ts", "promo_code",
    ],
    "platform_orders": [
        "order_id", "line_no", "customer_id",
        "product_id", "quantity", "unit_price_ghs",
        "discount_ghs", "order_ts", "promo_code",
    ],
    "products": [
        "product_id", "product_name", "list_price_ghs",
    ],
    "promotions": [
        "promo_code", "hero_product_id", "discount_pct",
        "starts_at_local", "ends_at_local",
    ],
    "finance_corrections": [
        "order_id", "line_no", "correct_discount_ghs",
        "reason", "raised_on",
    ],
}

DUPLICATE_CHECKS = {
    "legacy_clickstream": ["event_id"],
    "platform_clickstream": ["event_id"],
    "legacy_orders": ["order_id", "line_no"],
    "platform_orders": ["order_id", "line_no"],
    "finance_corrections": ["order_id", "line_no"],
}


def check_required_values(dataframe, dataset_name, null_counts):
    """Check null and blank values in mandatory columns."""

    failures = []
    blank_columns = []

    for column in REQUIRED_COLUMNS[dataset_name]:
        null_count = null_counts[column]

        if null_count:
            failures.append(
                f"{dataset_name}.{column}: {null_count} null values"
            )

        if (
            dataframe.schema[column].dataType.simpleString()
            == "string"
        ):
            blank_columns.append(column)

    # Check all required string columns in one Spark action.
    if blank_columns:
        blank_expressions = [
            F.count(
                F.when(
                    F.col(column).isNotNull()
                    & (F.trim(F.col(column)) == ""),
                    1,
                )
            ).alias(column)
            for column in blank_columns
        ]

        blank_counts = dataframe.agg(
            *blank_expressions
        ).first()

        for column in blank_columns:
            blank_count = blank_counts[column] or 0

            if blank_count:
                failures.append(
                    f"{dataset_name}.{column}: "
                    f"{blank_count} blank values"
                )

    return failures


def check_numeric_text(dataframe, dataset_name, column, target_type):
    """Count nonblank string values that cannot be cast."""

    expression = (
        f"try_cast(trim(`{column}`) AS {target_type})"
    )

    invalid_count = dataframe.filter(
        F.col(column).isNotNull()
        & (F.trim(F.col(column)) != "")
        & F.expr(f"{expression} IS NULL")
    ).count()

    if invalid_count:
        return (
            f"{dataset_name}.{column}: "
            f"{invalid_count} values cannot be parsed as {target_type}"
        )

    return None


def check_string_date(dataframe, dataset_name, column, date_format):
    """Check whether nonblank date strings can be parsed."""

    expression = (
        f"try_to_timestamp(`{column}`, '{date_format}')"
    )

    invalid_count = dataframe.filter(
        F.col(column).isNotNull()
        & (F.trim(F.col(column)) != "")
        & F.expr(f"{expression} IS NULL")
    ).count()

    if invalid_count:
        return (
            f"{dataset_name}.{column}: "
            f"{invalid_count} values have an invalid date format"
        )

    return None


def check_dataset_inventory(logger, datasets, failures):
    """Check that all expected source datasets were read."""

    actual = set(datasets)

    missing = EXPECTED_DATASETS - actual
    unexpected = actual - EXPECTED_DATASETS

    logger.info("SOURCE_DATASETS=%s", sorted(actual))

    if missing:
        failures.append(
            f"Missing source datasets: {sorted(missing)}"
        )

    if unexpected:
        failures.append(
            f"Unexpected source datasets: {sorted(unexpected)}"
        )


def check_dataset_metrics(logger, datasets, failures):
    """Report row counts, file counts and null counts."""

    logger.info("STEP 1: ROW, FILE AND NULL COUNTS")

    for name, dataframe in datasets.items():
        metrics = dataframe.agg(
            F.count("*").alias("rows"),
            F.countDistinct("source_file").alias("files"),
        ).first()

        row_count = metrics["rows"]
        file_count = metrics["files"]

        logger.info(
            "%s ROWS=%s FILES=%s",
            name,
            row_count,
            file_count,
        )

        if row_count == 0:
            failures.append(
                f"{name}: source dataset is empty"
            )

        if file_count == 0:
            failures.append(
                f"{name}: no source files were read"
            )

        null_counts = count_nulls(
            dataframe,
            NULL_CHECKS[name],
        )

        logger.info(
            "%s NULL_COUNTS=%s",
            name,
            null_counts,
        )

        failures.extend(
            check_required_values(
                dataframe,
                name,
                null_counts,
            )
        )


def check_duplicate_keys(logger, datasets):
    """Report duplicate keys and rows excluded for incomplete keys."""

    logger.info("STEP 2: DUPLICATE KEY OBSERVATIONS")

    for name, key_columns in DUPLICATE_CHECKS.items():
        dataframe = datasets[name]

        complete_key_condition = F.lit(True)
        incomplete_key_condition = F.lit(False)

        for column in key_columns:
            complete_key_condition = (
                complete_key_condition
                & F.col(column).isNotNull()
            )

            incomplete_key_condition = (
                incomplete_key_condition
                | F.col(column).isNull()
            )

        incomplete_rows = dataframe.filter(
            incomplete_key_condition
        ).count()

        result = duplicate_key_summary(
            dataframe.filter(complete_key_condition),
            key_columns,
        )

        logger.info(
            "%s KEY_COLUMNS=%s INCOMPLETE_KEY_ROWS=%s "
            "DUPLICATE_GROUPS=%s EXCESS_ROWS=%s",
            name,
            key_columns,
            incomplete_rows,
            result["duplicate_groups"],
            result["excess_rows"],
        )


def check_reference_keys(logger, datasets, failures):
    """Enforce unique product IDs and promotion codes."""

    logger.info("STEP 3: REFERENCE KEY VALIDATION")

    for name, key_columns in (
        ("products", ["product_id"]),
        ("promotions", ["promo_code"]),
    ):
        try:
            result = validate_unique_keys(
                datasets[name],
                key_columns,
                name,
            )

            logger.info(
                "%s UNIQUE_KEYS=PASSED RESULT=%s",
                name,
                result,
            )

        except ValueError as error:
            failures.append(str(error))
            logger.error(
                "%s UNIQUE_KEYS=FAILED ERROR=%s",
                name,
                error,
            )


def check_csv_values(logger, datasets, failures):
    """Check numeric and timestamp strings in CSV sources."""

    logger.info("STEP 4: CSV VALUE PARSEABILITY")

    checks = [
        ("promotions", "hero_product_id", "int"),
        ("promotions", "discount_pct", "decimal(5,2)"),
        ("finance_corrections", "line_no", "int"),
        (
            "finance_corrections",
            "correct_discount_ghs",
            "decimal(12,2)",
        ),
    ]

    for dataset_name, column, target_type in checks:
        problem = check_numeric_text(
            datasets[dataset_name],
            dataset_name,
            column,
            target_type,
        )

        if problem:
            failures.append(problem)
            logger.error("PARSEABILITY_FAILED %s", problem)
        else:
            logger.info(
                "%s.%s PARSEABILITY=PASSED",
                dataset_name,
                column,
            )

    for column in ("starts_at_local", "ends_at_local"):
        problem = check_string_date(
            datasets["promotions"],
            "promotions",
            column,
            "yyyy-MM-dd HH:mm",
        )

        if problem:
            failures.append(problem)
            logger.error("TIMESTAMP_PARSE_FAILED %s", problem)
        else:
            logger.info(
                "promotions.%s TIMESTAMP_PARSEABILITY=PASSED",
                column,
            )

    problem = check_string_date(
        datasets["finance_corrections"],
        "finance_corrections",
        "raised_on",
        "yyyy-MM-dd",
    )

    if problem:
        failures.append(problem)
        logger.error("DATE_PARSE_FAILED %s", problem)
    else:
        logger.info(
            "finance_corrections.raised_on DATE_PARSEABILITY=PASSED"
        )


def check_timestamp_ranges(logger, datasets):
    """Report timestamp ranges and out-of-window source records."""

    logger.info("STEP 5: TIMESTAMP RANGE OBSERVATIONS")

    start_date = F.lit(HISTORY_START).cast("date")
    end_date = F.lit(HISTORY_END_EXCLUSIVE).cast("date")

    timestamp_checks = [
        ("legacy_clickstream", "event_ts"),
        ("platform_clickstream", "event_ts"),
        ("legacy_orders", "order_ts"),
        ("platform_orders", "order_ts"),
    ]

    for name, timestamp_column in timestamp_checks:
        timestamp_date = F.to_date(timestamp_column)

        result = datasets[name].agg(
            F.min(timestamp_column).alias("minimum"),
            F.max(timestamp_column).alias("maximum"),
            F.sum(
                F.when(
                    (timestamp_date < start_date)
                    | (timestamp_date >= end_date),
                    1,
                ).otherwise(0)
            ).alias("outside_window"),
        ).first()

        logger.info(
            "%s %s_MIN=%s %s_MAX=%s "
            "OUTSIDE_HISTORY_WINDOW=%s",
            name,
            timestamp_column.upper(),
            result["minimum"],
            timestamp_column.upper(),
            result["maximum"],
            result["outside_window"] or 0,
        )


def main():
    """Execute full-history source validation."""

    spark = None

    with run_log(
        "03_validate_full_history",
        data_dir=str(DATA_DIR),
    ) as logger:

        try:
            spark = build_spark_session(
                "KloudKart-03-Validate-Full-History"
            )

            logger.info("DATA_DIRECTORY=%s", DATA_DIR)
            logger.info(
                "EXPECTED_HISTORY_WINDOW=%s to %s",
                HISTORY_START,
                "2026-09-30",
            )
            logger.info(
                "SPARK_SESSION_TIMEZONE=%s",
                spark.conf.get("spark.sql.session.timeZone"),
            )

            logger.info("READING SOURCE DATASETS")

            datasets = read_all_sources(
                spark,
                DATA_DIR,
            )

            failures = []

            check_dataset_inventory(
                logger,
                datasets,
                failures,
            )

            if failures:
                raise ValueError(
                    "; ".join(failures)
                )

            check_dataset_metrics(
                logger,
                datasets,
                failures,
            )

            check_duplicate_keys(
                logger,
                datasets,
            )

            check_reference_keys(
                logger,
                datasets,
                failures,
            )

            check_csv_values(
                logger,
                datasets,
                failures,
            )

            check_timestamp_ranges(
                logger,
                datasets,
            )

            if failures:
                logger.error(
                    "MANDATORY_VALIDATION_FAILURES=%s",
                    failures,
                )
                raise ValueError(
                    f"{len(failures)} mandatory validation failure(s)"
                )

            logger.info(
                "FULL-HISTORY SOURCE VALIDATION COMPLETED"
            )

        finally:
            stop_spark_session(spark)


if __name__ == "__main__":
    main()
