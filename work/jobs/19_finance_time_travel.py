"""Read the protected original and corrected Iceberg versions. No table writes."""
import json
import sys
from pathlib import Path
from uuid import uuid4

WORK = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORK))

from common.spark_results import bounded_rows, compare_rows
from pyspark import StorageLevel
from pyspark.sql import functions as F, Window
from common.iceberg_checks import current_snapshot, require_warehouse
from common.promotion_rules import business_time
from common.spark_session import build_spark_session, stop_spark_session
from common.write_guard import pipeline_access

NAMES = ("fact_order_line_original", "fact_order_line_corrected",
         "finance_correction_audit", "fact_promotion_performance")
KEY = ["source_system", "order_id", "line_no"]


def require(ok, message):
    if not ok:
        raise ValueError(message)


def check_tags(spark, ids):
    for table, sid in ids.items():
        refs = spark.table(table + ".refs").where(
            "name = 'module_5b_baseline' AND type = 'TAG'").select("snapshot_id").take(2)
        require(len(refs) == 1 and str(refs[0][0]) == sid, f"Baseline tag mismatch for {table}")


def unique(df, keys, label):
    require(not df.groupBy(*keys).count().where("count > 1").take(1),
            f"Duplicate or tied key in {label}")


def compare(original, corrected, audit, report):
    # Keep the latest version only. Fail on ties instead of silently choosing one.
    w = Window.partitionBy(*KEY).orderBy(F.col("exported_at").desc())
    old = (original.select(*KEY, "exported_at", "discount_ghs", "net_revenue_ghs",
                           "gross_line_value", "order_ts", "status", "category", "channel")
           .withColumn("rank_in_key", F.rank().over(w)).where("rank_in_key = 1")
           .drop("rank_in_key").persist(StorageLevel.DISK_ONLY))
    unique(old, KEY, "latest originals")
    unique(corrected, KEY, "corrected orders")
    audit.groupBy("application_status").count().show(truncate=False)
    applied = (audit.where("application_status = 'applied'")
               .select(F.lit("platform").alias("source_system"), "order_id", "line_no",
                       "correct_discount_ghs", "reason"))
    unique(applied, KEY, "applied instructions")
    require(not applied.where("reason IS NULL OR trim(reason) = '' OR correct_discount_ghs IS NULL").take(1),
            "Missing Finance reason or discount")
    targets = corrected.where("finance_corrected").select(*KEY, "discount_ghs", "finance_reason")
    differences = compare_rows(applied, targets)
    require(differences["missing"] == differences["additional"] == 0,
            "Applied discounts or reasons differ from corrected lines")
    print("APPLIED_REASON_AND_DISCOUNT_MATCH=PASS")

    a, b = old.alias("a"), corrected.alias("b")
    stable = ["exported_at", "gross_line_value", "order_ts", "status", "category", "channel"]
    invalid = (F.col("a.order_id").isNull() | F.col("b.order_id").isNull()
               | F.col("b.finance_corrected").isNull())
    for name in stable:
        invalid = invalid | ~F.col("a." + name).eqNullSafe(F.col("b." + name))
    for alias in ("a", "b"):
        gross, discount, net = (F.col(alias + "." + k) for k in
                                ("gross_line_value", "discount_ghs", "net_revenue_ghs"))
        invalid = invalid | gross.isNull() | discount.isNull() | net.isNull() | (net != gross - discount)
    invalid = invalid | (~F.col("b.finance_corrected") & (F.col("a.discount_ghs") != F.col("b.discount_ghs")))
    matched = (a.join(b, KEY, "full")
               .select(invalid.alias("invalid"), "a.order_ts", "a.channel", "a.exported_at",
                       "a.category", "a.status", "b.finance_corrected",
                       F.col("a.discount_ghs").alias("discount_before"),
                       F.col("b.discount_ghs").alias("discount_after"),
                       F.col("a.net_revenue_ghs").alias("net_before"),
                       F.col("b.net_revenue_ghs").alias("net_after"))
               .persist(StorageLevel.DISK_ONLY))
    require(not matched.where("invalid IS NULL OR invalid").take(1),
            "Unmatched keys, changed non-Finance attributes or inconsistent amounts")
    print("MATCHED_CURRENT_LINES=", matched.count())
    old.unpersist()
    sales = matched.where("status != 'cancelled'").withColumn("business_ts", business_time())
    for label, frame in (("ALL_APPLIED_LINES", matched.where("finance_corrected")),
                         ("NON_CANCELLED_HISTORY", sales)):
        print(label)
        frame.agg(F.count("*").alias("lines"), F.sum("discount_before"), F.sum("discount_after"),
                  F.sum("net_before"), F.sum("net_after"),
                  F.sum(F.col("net_after") - F.col("net_before")).alias("net_change_ghs")).show(truncate=False)

    unique(report, ["promo_code"], "promotion report")
    windows = report.select("promo_code", "starts_at_local", "ends_at_local",
                            F.col("category").alias("promo_category"), "promotion_net_revenue_ghs")
    by_promo = (sales.join(F.broadcast(windows),
                 (F.col("business_ts") >= F.col("starts_at_local")) &
                 (F.col("business_ts") < F.col("ends_at_local")) &
                 ((F.col("promo_category") == "ALL") | (F.col("category") == F.col("promo_category"))))
                .groupBy("promo_code").agg(F.sum("net_before").alias("before_ghs"),
                    F.sum("net_after").alias("after_ghs"),
                    F.sum(F.col("finance_corrected").cast("long")).alias("applied_lines")))
    rows = (bounded_rows(windows.join(by_promo, "promo_code", "left")
            .fillna(0, subset=["before_ghs", "after_ghs", "applied_lines"])
            .withColumn("delta_ghs", F.col("after_ghs") - F.col("before_ghs"))
            .orderBy("promo_code"), 74))
    require(len(rows) == 74 and all(r.after_ghs == r.promotion_net_revenue_ghs for r in rows),
            "Recomputed sales differ from the protected promotion report")
    print("PROMOTIONS_VERIFIED=", len(rows), "CHANGED=", sum(r.delta_ghs != 0 for r in rows))
    print("promo_code applied_lines before_ghs after_ghs delta_ghs")
    for r in rows:
        if r.applied_lines:
            print(r.promo_code, r.applied_lines, r.before_ghs, r.after_ghs, r.delta_ghs)
    matched.unpersist()


def main():
    baseline = json.loads((WORK / "evidence/module_5b_baseline.json").read_bytes())
    require(baseline["warehouse"] == "/home/jovyan/lake/warehouse"
            and baseline["reconciliation_status"] == "PASS", "Unverified baseline")
    ids = {"lake.curated." + n: str(baseline["snapshots"]["lake.curated." + n]) for n in NAMES}
    with pipeline_access("finance_review_" + uuid4().hex, read_only=True) as guard:
        spark = build_spark_session("05A-Finance-Time-Travel")
        try:
            require_warehouse(spark)
            require(spark.conf.get("spark.sql.catalog.lake.warehouse").removeprefix("file:").rstrip("/")
                    == baseline["warehouse"], "Live catalog required")
            guard.watch(ids, lambda t: current_snapshot(spark, t))
            check_tags(spark, ids)
            frames = []
            for table, sid in ids.items():
                print("VERSION_AS_OF", table, sid)
                frames.append(spark.read.option("versionAsOf", sid).table(table))
            compare(*frames)
            check_tags(spark, ids)
            guard.finish()
            print("TAGS_AND_MAIN_STABLE=PASS STATUS=SUCCESS")
        finally:
            stop_spark_session(spark)


if __name__ == "__main__":
    main()
