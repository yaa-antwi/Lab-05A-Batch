"""Reusable data quality checks."""

from pyspark.sql import functions as F


def count_nulls(df, columns):
    """Count null values across selected columns in one Spark action."""
    missing = sorted(set(columns) - set(df.columns))

    if missing:
        raise ValueError(f"Columns not found: {missing}")

    if not columns:
        return {}

    expressions = [
        F.count(F.when(F.col(name).isNull(), 1)).alias(name)
        for name in columns
    ]

    result = df.agg(*expressions).first()

    return {
        name: result[name] or 0
        for name in columns
    }


def validate_no_nulls(df, columns, dataset_name):
    """Fail when columns declared as required contain nulls."""
    counts = count_nulls(df, columns)
    failures = {
        name: count
        for name, count in counts.items()
        if count > 0
    }

    if failures:
        raise ValueError(
            f"{dataset_name} has nulls in required columns: {failures}"
        )

    return counts


def duplicate_key_summary(df, key_columns):
    """Count duplicate key groups and the number of excess rows."""
    if not key_columns:
        raise ValueError("Supply at least one key column.")

    missing = sorted(set(key_columns) - set(df.columns))

    if missing:
        raise ValueError(f"Key columns not found: {missing}")

    result = (
        df.groupBy(*key_columns)
        .count()
        .filter(F.col("count") > 1)
        .agg(
            F.count("*").alias("duplicate_groups"),
            F.sum(F.col("count") - 1).alias("excess_rows"),
        )
        .first()
    )

    return {
        "duplicate_groups": result["duplicate_groups"] or 0,
        "excess_rows": result["excess_rows"] or 0,
    }


def validate_unique_keys(df, key_columns, dataset_name):
    """Fail if a key contains nulls or duplicate complete values."""
    if not key_columns:
        raise ValueError("Supply at least one key column.")

    missing = sorted(set(key_columns) - set(df.columns))

    if missing:
        raise ValueError(f"Key columns not found: {missing}")

    null_condition = F.lit(False)

    for name in key_columns:
        null_condition = null_condition | F.col(name).isNull()

    null_key_rows = df.filter(null_condition).count()

    # Check duplicates only among rows with complete keys.
    duplicates = duplicate_key_summary(
        df.filter(~null_condition),
        key_columns,
    )

    if null_key_rows or duplicates["duplicate_groups"]:
        raise ValueError(
            f"{dataset_name} key validation failed. "
            f"Null-key rows: {null_key_rows}; duplicates: {duplicates}"
        )

    return {
        "null_key_rows": null_key_rows,
        **duplicates,
    }
