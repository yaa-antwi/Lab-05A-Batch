"""Tiny Spark checks for the clock, ordinary dates, and rounding. No table writes."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common.spark_session import build_spark_session, stop_spark_session
from common.promotion_rules import business_time, promotion_windows, add_lift


def main():
    spark = build_spark_session("05A-RuleChecks")
    try:
        orders = spark.sql("""
            SELECT * FROM VALUES
              ('app', timestamp '2026-05-01 00:15:00', date '2026-05-02', timestamp '2026-04-30 23:15:00'),
              ('app', timestamp '2026-05-01 00:15:00', date '2026-06-02', timestamp '2026-05-01 00:15:00'),
              ('app', timestamp '2025-12-01 00:15:00', date '2026-01-05', timestamp '2025-11-30 23:15:00'),
              ('web', timestamp '2025-03-17 18:15:00', date '2025-04-02', timestamp '2025-03-17 18:15:00')
            AS t(channel, order_ts, exported_at, expected)
        """)
        if orders.where(~business_time().eqNullSafe(orders.expected)).head(1):
            raise ValueError("Business clock mismatch")
        sales = spark.sql("""
            SELECT 'A' promo_code, 'ALL' category,
                timestamp '2025-03-17 18:00:00' starts_at_local,
                timestamp '2025-03-17 20:00:00' ends_at_local
        """)
        _, ordinary = promotion_windows(spark, sales)
        from pyspark.sql import functions as F
        day = F.col("candidate_date").cast("string")
        checks = ordinary.agg(
            F.count_if(day == "2025-03-10").alias("included"),
            F.count_if(day.isin("2025-03-17", "2025-07-14", "2024-12-16", "2025-01-06")).alias("excluded"),
        ).first()
        if not checks["included"] or checks["excluded"]:
            raise ValueError("Unexpected ordinary-day calendar")
        metrics = spark.sql("""
            SELECT 1 comparable_window_count, 3 promotion_views, 1 promotion_purchases,
                   1 promotion_cart_adds, 1 promotion_orders, 2.00 promotion_net_revenue_ghs,
                   2 baseline_views_per_window, 0 baseline_purchases_per_window,
                   1 baseline_cart_adds_per_window, 1 baseline_orders_per_window,
                   1.00 baseline_net_revenue_per_window
        """)
        row = add_lift(metrics).first()
        if row.promotion_view_to_buy != 0.3333 or row.purchases_lift_pct is not None or row.views_lift_pct != 50:
            raise ValueError("Unexpected ratios")
        print("PASS gateway boundaries, comparison dates, rounding and zero denominators")
    finally:
        stop_spark_session(spark)


if __name__ == "__main__":
    main()
