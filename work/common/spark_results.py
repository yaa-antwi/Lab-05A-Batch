"""Read small, complete summaries with an explicit size limit."""


def bounded_rows(frame, maximum):
    """Reject overflow instead of silently returning a partial report."""
    if not isinstance(maximum, int) or not 1 <= maximum <= 4096:
        raise ValueError("Expected a summary limit between 1 and 4096")
    rows = frame.take(maximum + 1)
    if len(rows) > maximum:
        raise ValueError(
            f"Summary exceeds {maximum} rows. Check grouping and input scope."
        )
    return rows


def compare_rows(expected, actual):
    """Count both sides and both differences in one duplicate-aware query.

    The caller aligns the columns by position. Grouping on the entire row
    preserves nulls and avoids relying on a hash as proof of equality.
    """
    from pyspark.sql import functions as F

    def tagged(frame, side):
        return frame.select(
            F.struct(*[F.col(c).alias(f"c{i}") for i, c in enumerate(frame.columns)]).alias("record"),
            F.lit(side).alias("side"),
        )

    records = tagged(expected, 1).union(tagged(actual, -1))
    groups = records.groupBy("record").agg(
        F.count_if(F.col("side") == 1).alias("before"),
        F.count_if(F.col("side") == -1).alias("after"),
    )
    delta = F.col("before") - F.col("after")
    return groups.agg(
        F.coalesce(F.sum("before"), F.lit(0)).alias("before"),
        F.coalesce(F.sum("after"), F.lit(0)).alias("after"),
        F.coalesce(F.sum(F.greatest(delta, F.lit(0))), F.lit(0)).alias("missing"),
        F.coalesce(F.sum(F.greatest(-delta, F.lit(0))), F.lit(0)).alias("additional"),
    ).first()
