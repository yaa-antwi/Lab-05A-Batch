#!/usr/bin/env python3
"""Benchmark Adwoa's original promotion report using Spark.

Preserves the original analyst's business logic for comparison.
Does not create, modify or delete any Iceberg tables.
"""

import argparse
import csv
import json
import math
import sys
import time

from pathlib import Path
from uuid import uuid4
from datetime import datetime, timezone

WORK_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORK_ROOT))

from common.spark_results import bounded_rows

from pyspark.sql import functions as F

from common.spark_session import build_spark_session
from common.source_readers import read_all_sources


DATA_ROOT = Path("/home/jovyan/data")
EVIDENCE_ROOT = WORK_ROOT / "evidence"

OUTPUT_COLUMNS = [
    "promo_code",
    "category",
    "starts_at",
    "views",
    "cart_adds",
    "purchases",
    "orders",
    "revenue_ghs",
    "view_to_buy",
]

COUNT_COLUMNS = [
    "views",
    "cart_adds",
    "purchases",
    "orders",
]


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def validate_environment():
    """Enforce the prescribed Spark container resource limits."""

    cgroup = Path("/sys/fs/cgroup")

    memory = int((cgroup / "memory.max").read_text().strip())
    swap = int((cgroup / "memory.swap.max").read_text().strip())

    quota, period = map(
        int,
        (cgroup / "cpu.max").read_text().split(),
    )

    require(memory == 6 * 1024**3, "Expected 6 GiB memory limit")
    require(swap == 0, "Expected swap to be disabled")
    require(quota == 4 * period, "Expected four CPUs")

    return {
        "memory_limit_bytes": memory,
        "swap_limit_bytes": swap,
        "cpu_limit": 4,
    }


def resolve_dataset(name):
    root = (DATA_ROOT / name).resolve()

    require(
        root.parent == DATA_ROOT,
        "Dataset must be directly inside the raw data directory",
    )

    require(root.is_dir(), f"Dataset not found: {root}")

    return root


def verify_file_coverage(root, sources):
    """Ensure the benchmark discovers the same files as Pandas."""

    expected_events = {
        str(path.resolve())
        for path in (root / "clickstream").rglob("*.parquet")
    }

    expected_orders = {
        str(path.resolve())
        for path in (root / "orders").rglob("*.parquet")
    }

    def input_files(names):
        return {
            str(Path(path.removeprefix("file:")).resolve())
            for name in names
            if name in sources
            for path in sources[name].inputFiles()
        }

    actual_events = input_files([
        "legacy_clickstream",
        "platform_clickstream",
    ])

    actual_orders = input_files([
        "legacy_orders",
        "platform_orders",
    ])

    require(
        actual_events == expected_events,
        "Clickstream file coverage differs from Pandas",
    )

    require(
        actual_orders == expected_orders,
        "Order file coverage differs from Pandas",
    )

    return {
        "clickstream_files": len(actual_events),
        "order_files": len(actual_orders),
    }


def prepare_events(sources, products):
    def project(frame):
        return frame.select(
            "product_id",
            "event_type",
            F.col("event_ts").cast("timestamp").alias("event_ts"),
        )

    events = project(
        sources["legacy_clickstream"]
    ).unionByName(
        project(sources["platform_clickstream"])
    )

    return events.join(
        F.broadcast(products),
        "product_id",
        "left",
    )


def prepare_orders(sources, products):
    def project(frame):
        return frame.select(
            "order_id",
            "product_id",
            "status",
            F.col("order_ts").cast("timestamp").alias("order_ts"),
            (
                F.col("quantity")
                * F.col("unit_price_ghs").cast("double")
                - F.col("discount_ghs").cast("double")
            ).alias("revenue"),
        )

    frames = [
        project(sources[name])
        for name in ("legacy_orders", "platform_orders")
        if name in sources
    ]

    require(bool(frames), "No order exports found")

    orders = frames[0]

    for frame in frames[1:]:
        orders = orders.unionByName(frame)

    return orders.join(
        F.broadcast(products),
        "product_id",
        "left",
    )


def prepare_promotions(sources):
    return sources["promotions"].select(
        "promo_code",
        "category",
        F.to_timestamp("starts_at_local").alias("starts_at"),
        F.to_timestamp("ends_at_local").alias("ends_at"),
    )


def promotion_windows(promotions):
    return promotions.withColumn(
        "join_date",
        F.explode(
            F.sequence(
                F.to_date("starts_at"),
                F.to_date(
                    F.expr("ends_at - INTERVAL 1 MICROSECOND")
                ),
            )
        ),
    )


def match_windows(frame, windows, timestamp):
    """Match source records to the original promotion windows."""

    return frame.alias("d").join(
        F.broadcast(windows).alias("p"),
        (
            F.to_date(F.col(f"d.{timestamp}"))
            == F.col("p.join_date")
        )
        & (F.col(f"d.{timestamp}") >= F.col("p.starts_at"))
        & (F.col(f"d.{timestamp}") < F.col("p.ends_at"))
        & (
            (F.col("p.category") == "ALL")
            | (F.col("d.category") == F.col("p.category"))
        ),
        "inner",
    )


def build_report(events, orders, promotions):
    windows = promotion_windows(promotions)

    event_metrics = (
        match_windows(
            events.filter(
                F.col("event_type").isin(
                    "page_view",
                    "cart_add",
                    "purchase",
                )
            ),
            windows,
            "event_ts",
        )
        .groupBy("p.promo_code")
        .agg(
            F.count_if(
                F.col("d.event_type") == "page_view"
            ).alias("views"),
            F.count_if(
                F.col("d.event_type") == "cart_add"
            ).alias("cart_adds"),
            F.count_if(
                F.col("d.event_type") == "purchase"
            ).alias("purchases"),
        )
    )

    order_metrics = (
        match_windows(
            orders.filter(
                F.col("status").isNull()
                | (F.col("status") != "cancelled")
            ),
            windows,
            "order_ts",
        )
        .groupBy("p.promo_code")
        .agg(
            F.countDistinct("d.order_id").alias("orders"),
            F.sum("d.revenue").alias("revenue_ghs"),
        )
    )

    return (
        promotions
        .join(event_metrics, "promo_code", "left")
        .join(order_metrics, "promo_code", "left")
        .fillna(0, subset=COUNT_COLUMNS + ["revenue_ghs"])
        .withColumn(
            "revenue_ghs",
            F.bround("revenue_ghs", 2),
        )
        .withColumn(
            "view_to_buy",
            F.when(
                F.col("views") > 0,
                F.bround(
                    F.col("purchases") / F.col("views"),
                    4,
                ),
            ),
        )
        .select(*OUTPUT_COLUMNS)
        .orderBy("promo_code")
    )


def compare_reports(rows, reference):
    """Compare the small report output, not the raw datasets."""

    with reference.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)

        require(
            reader.fieldnames == OUTPUT_COLUMNS,
            "Unexpected Pandas output columns",
        )

        expected_rows = list(reader)

    expected = {
        row["promo_code"]: row
        for row in expected_rows
    }

    actual = {
        row["promo_code"]: row
        for row in rows
    }

    require(
        len(expected) == len(expected_rows),
        "Duplicate promotion codes in Pandas report",
    )

    require(
        len(actual) == len(rows),
        "Duplicate promotion codes in Spark report",
    )

    require(
        set(expected) == set(actual),
        "Promotion codes differ",
    )

    differences = []

    for code, row in actual.items():
        baseline = expected[code]

        for column in COUNT_COLUMNS:
            if int(baseline[column]) != row[column]:
                differences.append({
                    "promo_code": code,
                    "column": column,
                    "pandas": baseline[column],
                    "spark": row[column],
                })

        for column in ("category", "starts_at"):
            if str(row[column]) != baseline[column]:
                differences.append({
                    "promo_code": code,
                    "column": column,
                    "pandas": baseline[column],
                    "spark": str(row[column]),
                })

        for column in ("revenue_ghs", "view_to_buy"):
            left = baseline[column]
            right = row[column]

            if left == "":
                matches = right is None
            else:
                matches = (
                    right is not None
                    and math.isclose(
                        float(left),
                        float(right),
                        rel_tol=0,
                        abs_tol=1e-8,
                    )
                )

            if not matches:
                differences.append({
                    "promo_code": code,
                    "column": column,
                    "pandas": left,
                    "spark": right,
                })

    return differences


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--dataset", required=True)
    parser.add_argument("--reference", type=Path)
    parser.add_argument("--validate-counts", action="store_true")

    args = parser.parse_args()

    root = resolve_dataset(args.dataset)

    run_id = uuid4().hex

    EVIDENCE_ROOT.mkdir(parents=True, exist_ok=True)

    prefix = EVIDENCE_ROOT / f"spark_{root.name}_{run_id}"

    evidence_path = prefix.with_suffix(".json")
    output_path = prefix.with_suffix(".csv")
    plan_path = prefix.with_suffix(".plan.txt")

    report = {
        "run_id": run_id,
        "dataset": str(root),
        "started_at": datetime.now(timezone.utc).isoformat(),
        "status": "FAILED",
        **validate_environment(),
    }

    spark = None
    started = time.perf_counter()

    try:
        spark = build_spark_session(
            f"05A-Analyst-Benchmark-{root.name}-{run_id}"
        )

        require(
            spark.conf.get("spark.sql.session.timeZone") == "UTC",
            "Expected UTC Spark session",
        )

        report["application_id"] = spark.sparkContext.applicationId
        report["spark_version"] = spark.version

        for key in (
            "spark.sql.shuffle.partitions",
            "spark.sql.adaptive.enabled",
            "spark.sql.files.maxPartitionBytes",
        ):
            report[key] = spark.conf.get(key)

        workload_started = time.perf_counter()

        sources = read_all_sources(spark, root)

        report.update(verify_file_coverage(root, sources))

        products = sources["products"].select(
            "product_id",
            "category",
        )

        events = prepare_events(sources, products)
        orders = prepare_orders(sources, products)
        promotions = prepare_promotions(sources)

        if args.validate_counts:
            from pyspark.sql import Observation
            event_count, order_count = Observation(), Observation()
            events = events.observe(event_count, F.count("*").alias("rows"))
            orders = orders.observe(order_count, F.count("*").alias("rows"))

        result = build_report(events, orders, promotions)

        rows = [
            row.asDict()
            for row in bounded_rows(result, 74)
        ]

        with output_path.open(
            "x",
            newline="",
            encoding="utf-8",
        ) as handle:
            writer = csv.DictWriter(
                handle,
                fieldnames=OUTPUT_COLUMNS,
            )

            writer.writeheader()
            writer.writerows(rows)

        report["workload_seconds"] = round(
            time.perf_counter() - workload_started,
            3,
        )

        report["promotion_rows"] = len(rows)
        report["output_columns"] = len(OUTPUT_COLUMNS)

        require(len(rows) == 74, "Expected 74 promotions")

        require(
            len({row["promo_code"] for row in rows}) == len(rows),
            "Duplicate promotion codes",
        )

        plan_path.write_text(
            result._jdf.queryExecution().toString(),
            encoding="utf-8",
        )

        # Validation runs after the measured report workload.
        validation_started = time.perf_counter()

        if args.validate_counts:
            report["loaded_events"] = event_count.get["rows"]
            report["loaded_order_lines"] = order_count.get["rows"]

            if root.name == "benchmark_0025":
                require(
                    report["loaded_events"] == 2_701_380,
                    "Event count differs from Pandas",
                )

                require(
                    report["loaded_order_lines"] == 133_211,
                    "Order-line count differs from Pandas",
                )

        if args.reference:
            differences = compare_reports(rows, args.reference)

            report["comparison_differences"] = differences
            report["comparison_difference_count"] = len(differences)

            require(
                not differences,
                "Spark output differs from Pandas",
            )

        report["validation_seconds"] = round(
            time.perf_counter() - validation_started,
            3,
        )

        report["status"] = "SUCCESS"

    except Exception as exc:
        report["error"] = str(exc)
        raise

    finally:
        if spark is not None:
            spark.stop()

        report["elapsed_seconds"] = round(
            time.perf_counter() - started,
            3,
        )

        report["finished_at"] = datetime.now(
            timezone.utc
        ).isoformat()

        report["peak_memory_bytes"] = int(
            Path("/sys/fs/cgroup/memory.peak").read_text().strip()
        )

        report["peak_memory_mib"] = round(
            report["peak_memory_bytes"] / 1024**2,
            2,
        )

        evidence_path.write_text(
            json.dumps(report, indent=2, default=str),
            encoding="utf-8",
        )

        print(json.dumps(report, indent=2, default=str))
        print(f"Evidence: {evidence_path}")


if __name__ == "__main__":
    main()