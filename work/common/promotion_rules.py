"""Business time and comparison windows shared by Jobs 04, 05 and 06."""
from pyspark.sql import functions as F

HISTORY_START = "2024-10-01"
HISTORY_END = "2026-09-30"
HISTORY_END_EXCLUSIVE = "2026-10-01"


def business_time():
    """Use the generator's export cycle to disambiguate both gateway boundaries.

    App orders for March 2025 through April 2026 were recorded an hour late.
    Regular exports occur on day 2 of the next month. The January 2026
    re-export also belongs to the affected period. Source order_ts stays intact.
    """
    recorded = F.col("order_ts").cast("timestamp")
    affected = (F.lower(F.trim("channel")) == "app") & F.to_date("exported_at").between(
        F.lit("2025-04-02").cast("date"), F.lit("2026-05-02").cast("date")
    )
    return F.when(affected, recorded - F.expr("INTERVAL 1 HOUR")).otherwise(recorded)


def promotion_windows(spark, promotions):
    """All supplied sales fit within one day, with an exclusive midnight allowed."""
    actual = promotions.select(
        "promo_code", "category", F.col("starts_at_local").alias("window_start"),
        F.col("ends_at_local").alias("window_end")
    )
    start = F.col("window_start")
    end = F.col("window_end")
    if actual.where(
        (F.to_date(start) != F.to_date(end - F.expr("INTERVAL 1 MICROSECOND")))
        | (start != F.date_trunc("minute", start)) | (end != F.date_trunc("minute", end))
    ).head(1):
        raise ValueError("Expected minute-aligned sales within one business day")

    day = F.col("candidate_date")
    calendar = spark.range(1).select(F.explode(F.sequence(
        F.to_date(F.lit(HISTORY_START)), F.to_date(F.lit(HISTORY_END))
    )).alias("candidate_date"))
    excluded = (
        ((F.month(day) == 12) & (F.dayofmonth(day) <= 24))
        | ((F.month(day) == 1) & (F.dayofmonth(day) <= 10))
        | day.between(F.to_date(F.lit("2025-07-12")), F.to_date(F.lit("2025-07-14")))
    )
    active = actual.select(F.to_date(start).alias("candidate_date")).distinct()
    ordinary = calendar.where(~excluded).join(F.broadcast(active), "candidate_date", "left_anti")
    offset = start - F.date_trunc("day", start)
    duration = end - start
    baseline = (
        actual.join(F.broadcast(ordinary), F.dayofweek(start) == F.dayofweek(day))
        .select("promo_code", "category", "candidate_date",
                (day.cast("timestamp") + offset).alias("window_start"),
                (day.cast("timestamp") + offset + duration).alias("window_end"))
    )
    return actual, baseline


def add_lift(frame):
    """Same denominators, rounding and undefined ratios for all three paths."""
    result = frame.withColumn("promotion_view_to_buy", F.when(
        F.col("promotion_views") > 0,
        F.round(F.col("promotion_purchases") / F.col("promotion_views"), 4)
    ))
    for metric in ("views", "cart_adds", "purchases", "orders", "net_revenue"):
        suffix = "_ghs" if metric == "net_revenue" else ""
        actual = F.col(f"promotion_{metric}{suffix}")
        base = F.col(f"baseline_{metric}_per_window")
        available = F.col("comparable_window_count") > 0
        result = (result
                  .withColumn(f"{metric}_difference", F.when(available, actual - base))
                  .withColumn(f"{metric}_lift_pct", F.when(
                      available & (base != 0), F.round((actual - base) / base * 100, 1))))
    return result
