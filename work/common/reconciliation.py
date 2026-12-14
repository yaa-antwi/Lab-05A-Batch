"""Reconciliation checks between pipeline stages."""

OUTCOMES = ("accepted", "duplicate", "rejected", "quarantined")


def count_outcomes(df, outcome_column):
    """Count records in each processing outcome using one Spark action."""
    if outcome_column not in df.columns:
        raise ValueError(
            f"Outcome column not found: {outcome_column}"
        )

    rows = df.groupBy(outcome_column).count().collect()
    counts = {
        row[outcome_column]: row["count"]
        for row in rows
    }

    unexpected = [
        value for value in counts
        if value not in OUTCOMES
    ]

    if unexpected:
        raise ValueError(
            f"Unexpected processing outcomes: "
            f"{sorted(str(value) for value in unexpected)}"
        )

    return {
        name: counts.get(name, 0)
        for name in OUTCOMES
    }


def reconcile_outcome_counts(input_count, outcome_counts, dataset_name):
    """Check that every input row has exactly one recorded outcome."""
    if input_count < 0:
        raise ValueError("Input count cannot be negative.")

    unexpected = set(outcome_counts) - set(OUTCOMES)

    if unexpected:
        raise ValueError(
            f"{dataset_name} has unexpected outcomes: "
            f"{sorted(unexpected)}"
        )

    if any(
        not isinstance(count, int) or count < 0
        for count in outcome_counts.values()
    ):
        raise ValueError(
            f"{dataset_name} has invalid outcome counts."
        )

    accounted_for = sum(outcome_counts.values())

    if input_count != accounted_for:
        raise ValueError(
            f"{dataset_name} reconciliation failed: "
            f"{input_count} input rows, "
            f"{accounted_for} accounted for."
        )

    return {
        "dataset": dataset_name,
        "input_count": input_count,
        "outcome_counts": {
            name: outcome_counts.get(name, 0)
            for name in OUTCOMES
        },
        "accounted_for": accounted_for,
        "passed": True,
    }


def reconcile_loaded_data(expected_df, loaded_df, columns, dataset_name):
    """Compare expected and loaded records, preserving duplicate counts."""
    missing_expected = sorted(set(columns) - set(expected_df.columns))
    missing_loaded = sorted(set(columns) - set(loaded_df.columns))

    if missing_expected or missing_loaded:
        raise ValueError(
            f"{dataset_name} comparison columns missing. "
            f"Expected: {missing_expected}; loaded: {missing_loaded}"
        )

    expected = expected_df.select(*columns)
    loaded = loaded_df.select(*columns)

    if expected.schema != loaded.schema:
        raise ValueError(
            f"{dataset_name} schemas differ after loading."
        )

    missing_rows = expected.exceptAll(loaded).count()
    unexpected_rows = loaded.exceptAll(expected).count()

    if missing_rows or unexpected_rows:
        raise ValueError(
            f"{dataset_name} load reconciliation failed. "
            f"Missing rows: {missing_rows}; "
            f"unexpected rows: {unexpected_rows}."
        )

    return {
        "dataset": dataset_name,
        "missing_rows": missing_rows,
        "unexpected_rows": unexpected_rows,
        "passed": True,
    }
