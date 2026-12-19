#!/usr/bin/env python3
"""Prepare the reconciled historical baseline for Module 5B.

Uses existing reconciliation evidence.

Does not start Spark, modify Iceberg tables,
or duplicate historical data.
"""

import argparse
import re
import json

from datetime import datetime, timezone
from pathlib import Path


WORK_ROOT = Path(__file__).resolve().parents[1]
EVIDENCE_DIR = WORK_ROOT / "evidence"


OUTPUT = EVIDENCE_DIR / "module_5b_baseline.json"

WAREHOUSE = "/home/jovyan/lake/warehouse"

CATEGORIES = (
    "Appliances",
    "Fashion",
    "Groceries",
    "Phones and Accessories",
)

EVENT_MAPPING = {
    "page_view": "views",
    "cart_add": "cart_additions",
    "purchase": "purchase_events",
}

EXPECTED_EVENTS = 107_493_310

EXPECTED_SOURCES = {
    "legacy_clickstream": 35_338_244,
    "platform_clickstream": 72_585_144,
    "legacy_orders": 1_594_772,
    "platform_orders": 3_715_518,
    "finance_corrections": 1_891,
}

EXPECTED_TABLES = {
    f"lake.curated.{name}"
    for name in (
        "fact_clickstream_event",
        "fact_order_line_original",
        "fact_order_line_corrected",
        "finance_correction_audit",
        "dim_product",
        "dim_promotion",
        "source_reconciliation_counts",
        "source_exceptions",
        "fact_promotion_performance",
    )
}


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def load_reconciliation(source):
    report = json.loads(
        source.read_text(encoding="utf-8")
    )

    require(
        report["status"] == "SUCCESS",
        "Reconciliation collection did not succeed.",
    )

    require(
        report["warehouse"] == WAREHOUSE,
        "Incorrect historical warehouse.",
    )

    require(
        report["snapshots_stable"] is True,
        "Historical snapshots were unstable.",
    )

    snapshots = report["candidate_snapshots"]

    require(
        snapshots == report["final_snapshots"],
        "Historical snapshot mismatch.",
    )

    require(
        set(snapshots) == EXPECTED_TABLES,
        "Incomplete historical snapshot references.",
    )

    for table, snapshot in snapshots.items():
        require(
            str(snapshot).isdigit()
            and int(snapshot) > 0,
            f"Invalid snapshot ID: {table}",
        )

    return report


def reconcile_sources(report):
    totals = {}
    accepted_events = 0
    excluded_events = 0
    expected_exceptions = {}

    for row in report["source_reconciliation"]:
        source = row["source_name"]
        outcome = row["outcome"]
        records = row["records"]

        totals[source] = (
            totals.get(source, 0) + records
        )

        if source.endswith("_clickstream"):

            if outcome == "accepted":
                accepted_events += records

            else:
                excluded_events += records

                key = (
                    source,
                    outcome,
                    row["reason"],
                )

                expected_exceptions[key] = records

    actual_exceptions = {
        (
            row["source_name"],
            row["outcome"],
            row["reason"],
        ): row["count"]

        for row in report["source_exceptions"]
    }

    require(
        totals == EXPECTED_SOURCES,
        "Source totals do not reconcile.",
    )

    require(
        expected_exceptions == actual_exceptions,
        "Exception counts do not reconcile.",
    )

    require(
        accepted_events == EXPECTED_EVENTS,
        "Accepted clickstream count mismatch.",
    )

    raw_events = (
        totals["legacy_clickstream"]
        + totals["platform_clickstream"]
    )

    require(
        raw_events == accepted_events + excluded_events,
        "Unaccounted clickstream records.",
    )

    return {
        "source_totals": totals,
        "raw_clickstream": raw_events,
        "accepted_clickstream": accepted_events,
        "excluded_clickstream": excluded_events,
        "unaccounted_clickstream": 0,
        "outcomes": report["source_reconciliation"],
        "exceptions": report["source_exceptions"],
    }


def build_category_metrics(report):
    categories = {
        category: {
            "views": 0,
            "cart_additions": 0,
            "purchase_events": 0,
        }

        for category in CATEGORIES
    }

    event_totals = {}

    first_dates = []
    last_dates = []

    for row in report["clickstream"]:
        event_type = row["event_type"]
        category = row["category"]
        count = row["events"]

        event_totals[event_type] = (
            event_totals.get(event_type, 0) + count
        )

        require(
            row["missing_timestamps"] == 0,
            "Historical event timestamps are missing.",
        )

        first_dates.append(row["first_event_date"])
        last_dates.append(row["last_event_date"])

        if event_type not in EVENT_MAPPING:
            continue

        require(
            category in categories,
            f"Unexpected scoreboard category: {category}",
        )

        require(
            row["missing_product_ids"] == 0,
            "Scoreboard event has missing product IDs.",
        )

        metric = EVENT_MAPPING[event_type]

        categories[category][metric] += count

    require(
        sum(event_totals.values()) == EXPECTED_EVENTS,
        "Historical event totals do not reconcile.",
    )

    totals = {
        metric: sum(
            row[metric]
            for row in categories.values()
        )

        for metric in EVENT_MAPPING.values()
    }

    return {
        "first_event_date": min(first_dates),
        "last_event_date": max(last_dates),
        "proposed_cutoff_exclusive_utc": (
            "2026-10-01T00:00:00Z"
        ),
        "event_mapping": EVENT_MAPPING,
        "event_totals": event_totals,
        "category_metrics": categories,
        "scoreboard_metric_totals": totals,
    }


def reconcile_orders(report):
    orders = report["orders"]

    original = orders["original_total"]
    corrected = orders["corrected_total"]

    require(
        original == 5_310_290,
        "Original order-line count mismatch.",
    )

    require(
        corrected == 5_089_479,
        "Corrected order-line count mismatch.",
    )

    statuses = {}
    finance_corrected = 0

    for row in orders["corrected_by_outcome"]:
        status = row["status"]
        count = row["order_lines"]

        statuses[status] = (
            statuses.get(status, 0) + count
        )

        if row["finance_corrected"] is True:
            finance_corrected += count

    require(
        sum(statuses.values()) == corrected,
        "Order status totals do not reconcile.",
    )

    require(
        finance_corrected == 1_884,
        "Finance-corrected order-line count mismatch.",
    )

    return {
        "original_export_versions": original,
        "corrected_order_lines": corrected,
        "order_line_reduction": original - corrected,
        "corrected_lines_by_status": statuses,
        "finance_corrected_lines": finance_corrected,
    }


def reconcile_finance(report):
    finance = report["finance_reconciliation"]

    expected = {
        "applied": 1_884,
        "duplicate": 2,
        "unmatched": 5,
    }

    require(
        finance["passed"] is True,
        "Finance reconciliation failed.",
    )

    require(
        finance["actual"] == expected,
        "Finance outcomes do not reconcile.",
    )

    return {
        "instructions": sum(expected.values()),
        "outcomes": expected,
        "unaccounted_instructions": 0,
    }


def reconcile_products(report):
    products = {}

    for row in report["product_categories"]:
        category = row["category"]

        require(
            row["products"] == row["distinct_products"],
            f"Duplicate product IDs within {category}",
        )

        products[category] = row["products"]

    require(
        set(products) == set(CATEGORIES),
        "Historical category mismatch.",
    )

    require(
        sum(products.values()) == 1_200,
        "Product count mismatch.",
    )

    return products


def select_input():
    """Require a specific report so an unrelated run cannot be selected by date."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reconciliation", required=True, metavar="FILENAME",
                        help="Exact handover_reconciliation filename in work/evidence")
    name = parser.parse_args().reconciliation
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}_\d{6}_\d{6}_handover_reconciliation\.json", name):
        parser.error("Expected a timestamped handover_reconciliation filename without directories.")
    folder = WORK_ROOT / "evidence"
    path = folder / name
    if not path.is_file() or path.is_symlink():
        parser.error(f"Expected a regular report file at {path}")
    return path


def main():
    source = select_input()
    report = load_reconciliation(source)

    sources = reconcile_sources(report)
    clickstream = build_category_metrics(report)
    orders = reconcile_orders(report)
    finance = reconcile_finance(report)
    products = reconcile_products(report)

    baseline = {
        "baseline_version": 1,
        "created_at": datetime.now(
            timezone.utc
        ).isoformat(),

        "source_module": "05A",
        "target_module": "05B",

        "reconciliation_status": "PASS",
        "handover_status": "PENDING_APPROVAL",

        "warehouse": WAREHOUSE,

        "snapshots": {
            table: str(snapshot)

            for table, snapshot
            in report["candidate_snapshots"].items()
        },

        "source_reconciliation": sources,
        "historical_clickstream": clickstream,
        "historical_orders": orders,
        "finance_reconciliation": finance,
        "product_categories": products,

        "consumption_contract": {
            "historical_access": "read_only",
            "use_explicit_snapshots": True,
            "streaming_writes_to_history": False,
            "seed_live_scoreboard_with_history": False,
            "purchase_events_equal_finance_orders": (
                "NOT_ESTABLISHED"
            ),
        },

        "retention": {
            "status": "PENDING",
            "snapshot_expiration_allowed": False,
        },

        "outstanding": [
            "Confirm streaming feed date boundary.",
            "Confirm Finance daily purchase counting grain.",
            "Confirm order-version reduction explanation "
            "against existing Job 04 evidence.",
            "Protect accepted historical snapshots.",
        ],

        "evidence": {
            "historical_verification": (
                report["historical_evidence"]
            ),
            "handover_reconciliation": str(source),
        },
    }

    require(
        not OUTPUT.exists(),
        f"Baseline already exists: {OUTPUT}",
    )

    temporary = OUTPUT.with_suffix(".json.tmp")

    temporary.write_text(
        json.dumps(baseline, indent=2),
        encoding="utf-8",
    )

    temporary.replace(OUTPUT)

    print("SOURCE_RECONCILIATION=PASS")
    print("CLICKSTREAM_RECONCILIATION=PASS")
    print("ORDER_TOTALS_RECONCILIATION=PASS")
    print("FINANCE_RECONCILIATION=PASS")
    print("PRODUCT_CATEGORY_RECONCILIATION=PASS")

    print("\nHISTORICAL CATEGORY METRICS")

    for category, metrics in (
        clickstream["category_metrics"].items()
    ):
        print(category, metrics)

    print("\nSNAPSHOT_REFERENCES=9")
    print("HANDOVER_STATUS=PENDING_APPROVAL")
    print(f"BASELINE={OUTPUT}")
    print("STATUS=SUCCESS")


if __name__ == "__main__":
    main()
