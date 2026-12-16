
#!/usr/bin/env python3
"""Job 04: build the curated Iceberg tables for DE05 05A.

Raw sources remain untouched.

Outputs:
    fact_clickstream_event
    fact_order_line_original
    fact_order_line_corrected
    finance_correction_audit
    dim_product
    dim_promotion
    source_reconciliation_counts
    source_exceptions
    fact_promotion_performance

The existing row-level source_reconciliation table is preserved.
"""

import sys
import time
from contextlib import contextmanager
from functools import reduce
from pathlib import Path

WORK_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORK_ROOT))

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType
from pyspark.storagelevel import StorageLevel

from common.config import DATA_DIR
from common.run_logging import run_log
from common.source_readers import read_all_sources
from common.spark_session import build_spark_session, stop_spark_session


# ---------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------

CATALOG = "lake"
NAMESPACE = "curated"

HISTORY_START = "2024-10-01"
HISTORY_END = "2026-09-30"
HISTORY_END_EXCLUSIVE = "2026-10-01"

MONEY = DecimalType(18, 2)

TABLES = {
    name: f"{CATALOG}.{NAMESPACE}.{name}"
    for name in [
        "fact_clickstream_event",
        "fact_order_line_original",
        "fact_order_line_corrected",
        "finance_correction_audit",
        "dim_product",
        "dim_promotion",
        "source_reconciliation_counts",
        "source_exceptions",
        "fact_promotion_performance",
    ]
}

PLATFORM_PAYLOAD_FIELDS = [
    "session_id",
    "customer_id",
    "product_id",
    "event_type",
    "event_ts",
    "price_pesewas",
    "device",
    "city",
    "referrer",
    "order_id",
    "app_version",
]

EVENT_TYPE_MAP = {
    "view": "page_view",
    "add_to_cart": "cart_add",
}

METRIC_EVENT_TYPES = [
    "page_view",
    "cart_add",
    "purchase",
]

CURATED_EVENT_COLUMNS = [
    "event_id",
    "source_system",
    "event_ts",
    "event_date",
    "event_month",
    "event_type",
    "customer_id",
    "product_id",
    "category",
    "order_id",
    "price_ghs",
    "session_id",
    "device",
    "city",
    "referrer",
    "app_version",
    "source_file",
]

# Keep the shared 107m-row DataFrame narrow.
# Platform resend payload fields are checked directly against the
# platform source and are not carried through the combined cache.
EVENT_WORK_COLUMNS = list(dict.fromkeys(
    CURATED_EVENT_COLUMNS
    + [
        "outcome",
        "is_resend",
        "business_month",
    ]
))

CURATED_ORDER_COLUMNS = [
    "order_id",
    "line_no",
    "source_system",
    "customer_id",
    "product_id",
    "category",
    "quantity",
    "unit_price_ghs",
    "discount_ghs",
    "promo_code",
    "order_ts",
    "order_date",
    "order_month",
    "channel",
    "city",
    "status",
    "exported_at",
    "export_date",
    "source_file",
    "gross_line_value",
    "net_revenue_ghs",
]

ORDER_KEY = [
    "source_system",
    "order_id",
    "line_no",
]

OUTCOME_REASONS = {
    "accepted": (
        "Distinct original event inside the history window; "
        "included in fact_clickstream_event."
    ),
    "duplicate_resend": (
        "Verified resend of an original event; excluded from distinct events."
    ),
    "outside_history_window": (
        "Timestamp outside the defined history window."
    ),
    "rejected_missing_timestamp": (
        "No usable timestamp; cannot be placed in the history."
    ),
    "accepted_export_version": (
        "Order-line export version retained in fact_order_line_original."
    ),
    "applied": (
        "Finance correction applied once to the current order line."
    ),
    "duplicate": (
        "Identical repeated Finance input; not applied again."
    ),
    "unmatched": (
        "No matching current platform order line; retained for Finance review."
    ),
}


# ---------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------

@contextmanager
def timed(logger, label):
    started = time.perf_counter()
    logger.info("START %s", label)

    try:
        yield
    finally:
        logger.info(
            "END %s seconds=%.1f",
            label,
            time.perf_counter() - started,
        )


def require_columns(df, columns, label):
    missing = sorted(set(columns) - set(df.columns))

    if missing:
        raise ValueError(
            f"{label} is missing required columns: {missing}"
        )


def union_frames(frames):
    return reduce(
        lambda a, b: a.unionByName(
            b,
            allowMissingColumns=True,
        ),
        frames,
    )


def row_fingerprint(columns):
    return F.sha2(
        F.to_json(
            F.struct(
                *[
                    F.col(c).cast("string").alias(c)
                    for c in columns
                ]
            )
        ),
        256,
    )


def validate_unique(df, keys, label):
    if (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .head(1)
    ):
        raise ValueError(
            f"{label} contains duplicate keys: {keys}"
        )


def persist_and_count(
    df,
    label,
    cached,
    logger,
    level=StorageLevel.DISK_ONLY,
):
    df.persist(level)
    cached.append(df)

    rows = df.count()

    logger.info(
        "%s rows=%s",
        label,
        f"{rows:,}",
    )

    return rows


def write_iceberg(df, table, partition_column=None):
    """Create a table once, then overwrite its contents on a full rebuild."""
    spark = df.sparkSession

    if spark.catalog.tableExists(table):
        df.writeTo(table).overwrite(F.lit(True))
        return

    writer = df.writeTo(table)

    if partition_column:
        writer = writer.partitionedBy(
            F.col(partition_column)
        )

    writer.create()


def verify_written(spark, table, expected_rows, logger):
    actual = spark.table(table).count()

    logger.info(
        "READBACK table=%s expected=%s actual=%s",
        table,
        f"{expected_rows:,}",
        f"{actual:,}",
    )

    if actual != expected_rows:
        raise ValueError(
            f"{table}: read-back {actual:,} rows, "
            f"expected {expected_rows:,}"
        )


def evolve_finance_audit_schema(spark):
    """Add missing audit fields without dropping existing table history."""
    table = TABLES["finance_correction_audit"]

    if not spark.catalog.tableExists(table):
        return

    existing_columns = set(
        spark.table(table).columns
    )

    new_columns = []

    if "instruction_number" not in existing_columns:
        new_columns.append("instruction_number INT")

    if "source_key" not in existing_columns:
        new_columns.append("source_key STRING")

    if new_columns:
        spark.sql(
            f"ALTER TABLE {table} "
            f"ADD COLUMNS ({', '.join(new_columns)})"
        )


# ---------------------------------------------------------------------
# Sources and reference data
# ---------------------------------------------------------------------

def load_sources(spark):
    sources = read_all_sources(spark)

    required = {
        "legacy_clickstream",
        "platform_clickstream",
        "legacy_orders",
        "platform_orders",
        "products",
        "promotions",
        "finance_corrections",
    }

    missing = required - set(sources)

    if missing:
        raise ValueError(
            f"Source reader did not return: {sorted(missing)}"
        )

    return sources


def build_products(source):
    require_columns(
        source,
        ["product_id", "category"],
        "products",
    )

    products = source.withColumn(
        "product_id",
        F.col("product_id").cast("int"),
    )

    validate_unique(
        products,
        ["product_id"],
        "products",
    )

    return products


def build_promotions(source):
    require_columns(
        source,
        [
            "promo_code",
            "promo_name",
            "category",
            "hero_product_id",
            "discount_pct",
            "starts_at_local",
            "ends_at_local",
        ],
        "promotions",
    )

    fmt = "yyyy-MM-dd HH:mm"

    promotions = (
        source
        .withColumn("promo_code", F.trim("promo_code"))
        .withColumn(
            "hero_product_id",
            F.col("hero_product_id").cast("int"),
        )
        .withColumn(
            "discount_pct",
            F.col("discount_pct").cast("double"),
        )
        .withColumn(
            "starts_at_local",
            F.to_timestamp("starts_at_local", fmt),
        )
        .withColumn(
            "ends_at_local",
            F.to_timestamp("ends_at_local", fmt),
        )
    )

    validate_unique(
        promotions,
        ["promo_code"],
        "promotions",
    )

    invalid = promotions.filter(
        F.col("promo_code").isNull()
        | (F.col("promo_code") == "")
        | F.col("starts_at_local").isNull()
        | F.col("ends_at_local").isNull()
        | (
            F.col("ends_at_local")
            <= F.col("starts_at_local")
        )
    )

    if invalid.head(1):
        raise ValueError(
            "promotions contain an invalid code or time window"
        )

    return promotions


# ---------------------------------------------------------------------
# Clickstream
# ---------------------------------------------------------------------

def normalise_clickstream(
    source,
    source_system,
    product_categories,
):
    require_columns(
        source,
        [
            "event_id",
            "event_ts",
            "event_type",
            "customer_id",
            "product_id",
            "order_id",
            "source_file",
        ],
        f"{source_system} clickstream",
    )

    type_lookup = F.create_map(
        *[
            F.lit(x)
            for pair in EVENT_TYPE_MAP.items()
            for x in pair
        ]
    )

    event_type = F.lower(
        F.trim(F.col("event_type"))
    )

    if source_system == "platform":
        require_columns(
            source,
            ["price_pesewas"],
            "platform clickstream",
        )

        price = (
            F.col("price_pesewas").cast("decimal(18,2)")
            / F.lit(100)
        ).cast(MONEY)
    else:
        require_columns(
            source,
            ["price_ghs"],
            "legacy clickstream",
        )

        price = F.col("price_ghs").cast(MONEY)

    df = (
        source
        .withColumn("source_system", F.lit(source_system))
        .withColumn(
            "event_id",
            F.col("event_id").cast("string"),
        )
        .withColumn(
            "event_ts",
            F.col("event_ts").cast("timestamp"),
        )
        .withColumn(
            "event_type",
            F.coalesce(
                F.try_element_at(type_lookup, event_type),
                event_type,
            ),
        )
        .withColumn(
            "customer_id",
            F.col("customer_id").cast("long"),
        )
        .withColumn(
            "product_id",
            F.col("product_id").cast("int"),
        )
        .withColumn(
            "order_id",
            F.col("order_id").cast("string"),
        )
        .withColumn("price_ghs", price)
        .withColumn("event_date", F.to_date("event_ts"))
        .withColumn(
            "event_month",
            F.date_format("event_ts", "yyyy-MM"),
        )
        .withColumn(
            "is_resend",
            F.lower(
                F.coalesce("source_file", F.lit(""))
            ).contains("resend"),
        )
    )

    outcome = (
        F.when(
            F.col("is_resend"),
            "duplicate_resend",
        )
        .when(
            F.col("event_ts").isNull(),
            "rejected_missing_timestamp",
        )
        .when(
            ~F.col("event_date").between(
                HISTORY_START,
                HISTORY_END,
            ),
            "outside_history_window",
        )
        .otherwise("accepted")
    )

    df = (
        df
        .withColumn("outcome", outcome)
        .withColumn(
            "business_month",
            F.coalesce(
                F.col("event_month"),
                F.lit("UNASSIGNED"),
            ),
        )
        .join(
            F.broadcast(product_categories),
            "product_id",
            "left",
        )
    )

    available_columns = [
        column
        for column in EVENT_WORK_COLUMNS
        if column in df.columns
    ]

    return df.select(*available_columns)


def verify_platform_resends(platform_source, logger):
    """Compare every resend with its original using all 11 payload fields."""
    require_columns(
        platform_source,
        [
            "event_id",
            "source_file",
            *PLATFORM_PAYLOAD_FIELDS,
        ],
        "platform clickstream source",
    )

    type_lookup = F.create_map(
        *[
            F.lit(x)
            for pair in EVENT_TYPE_MAP.items()
            for x in pair
        ]
    )

    event_type = F.lower(F.trim(F.col("event_type")))

    # Apply the same normalisations used by normalise_clickstream.
    # price_pesewas is deliberately retained in its source representation,
    # as it was in the original resend comparison.
    platform = (
        platform_source
        .withColumn(
            "event_id",
            F.col("event_id").cast("string"),
        )
        .withColumn(
            "event_ts",
            F.col("event_ts").cast("timestamp"),
        )
        .withColumn(
            "event_type",
            F.coalesce(
                F.try_element_at(type_lookup, event_type),
                event_type,
            ),
        )
        .withColumn(
            "customer_id",
            F.col("customer_id").cast("long"),
        )
        .withColumn(
            "product_id",
            F.col("product_id").cast("int"),
        )
        .withColumn(
            "is_resend",
            F.lower(
                F.coalesce("source_file", F.lit(""))
            ).contains("resend"),
        )
        .select(
            "event_id",
            "is_resend",
            *PLATFORM_PAYLOAD_FIELDS,
        )
    )

    resends = platform.filter(
        F.col("is_resend")
    )

    resend_ids = resends.select(
        "event_id"
    ).distinct()

    originals = (
        platform
        .filter(~F.col("is_resend"))
        .join(
            resend_ids,
            "event_id",
            "left_semi",
        )
        .select(
            "event_id",
            F.lit(True).alias("_has_original"),
            *[
                F.col(c).alias(f"_o_{c}")
                for c in PLATFORM_PAYLOAD_FIELDS
            ],
        )
    )

    changed = reduce(
        lambda a, b: a | b,
        [
            ~F.col(c).eqNullSafe(F.col(f"_o_{c}"))
            for c in PLATFORM_PAYLOAD_FIELDS
        ],
    )

    stats = (
        resends
        .join(originals, "event_id", "left")
        .agg(
            F.count(F.lit(1)).alias("joined_rows"),
            F.countDistinct("event_id").alias(
                "distinct_resend_ids"
            ),
            F.sum(
                F.when(
                    F.col("_has_original").isNull(),
                    1,
                ).otherwise(0)
            ).alias("without_original"),
            F.sum(
                F.when(
                    F.col("_has_original") & changed,
                    1,
                ).otherwise(0)
            ).alias("payload_differs"),
        )
        .first()
    )

    logger.info(
        "RESEND_CHECK %s",
        stats.asDict(),
    )

    if (
        stats["without_original"]
        or stats["payload_differs"]
        or stats["joined_rows"] != stats["distinct_resend_ids"]
    ):
        raise ValueError(
            "Platform resend verification failed. "
            f"Details: {stats.asDict()}"
        )


def build_events(sources, products, logger, cached):
    product_categories = products.select(
        "product_id",
        "category",
    )

    events_all = union_frames([
        normalise_clickstream(
            sources["legacy_clickstream"],
            "legacy",
            product_categories,
        ),
        normalise_clickstream(
            sources["platform_clickstream"],
            "platform",
            product_categories,
        ),
    ])

    require_columns(
        events_all,
        EVENT_WORK_COLUMNS,
        "Combined clickstream working DataFrame",
    )

    persist_and_count(
        events_all,
        "All raw clickstream rows (with outcomes)",
        cached,
        logger,
        StorageLevel.DISK_ONLY,
    )

    for row in (
        events_all
        .groupBy("source_system", "outcome")
        .count()
        .orderBy("source_system", "outcome")
        .collect()
    ):
        logger.info(
            "EVENT_OUTCOME %s %s %s",
            row["source_system"],
            row["outcome"],
            f"{row['count']:,}",
        )

    for row in (
        events_all
        .filter(F.col("outcome") == "accepted")
        .groupBy("source_system", "event_type")
        .count()
        .orderBy("source_system", "event_type")
        .collect()
    ):
        logger.info(
            "EVENT_TYPE %s %s %s",
            row["source_system"],
            row["event_type"],
            f"{row['count']:,}",
        )

    verify_platform_resends(
        sources["platform_clickstream"],
        logger,
    )

    curated = (
        events_all
        .filter(F.col("outcome") == "accepted")
        .select(*CURATED_EVENT_COLUMNS)
    )

    return events_all, curated


# ---------------------------------------------------------------------
# Orders
# ---------------------------------------------------------------------

def normalise_orders(
    source,
    source_system,
    product_categories,
):
    require_columns(
        source,
        [
            "order_id",
            "line_no",
            "order_ts",
            "customer_id",
            "product_id",
            "quantity",
            "unit_price_ghs",
            "discount_ghs",
            "promo_code",
            "channel",
            "city",
            "status",
            "exported_at",
            "export_date",
            "source_file",
        ],
        f"{source_system} orders",
    )

    df = (
        source
        .withColumn("source_system", F.lit(source_system))
        .withColumn(
            "order_id",
            F.col("order_id").cast("string"),
        )
        .withColumn(
            "line_no",
            F.col("line_no").cast("int"),
        )
        .withColumn(
            "order_ts",
            F.col("order_ts").cast("timestamp"),
        )
        .withColumn(
            "customer_id",
            F.col("customer_id").cast("string"),
        )
        .withColumn(
            "product_id",
            F.col("product_id").cast("int"),
        )
        .withColumn(
            "quantity",
            F.col("quantity").cast("int"),
        )
        .withColumn(
            "unit_price_ghs",
            F.col("unit_price_ghs").cast(MONEY),
        )
        .withColumn(
            "discount_ghs",
            F.col("discount_ghs").cast(MONEY),
        )
        .withColumn(
            "status",
            F.lower(F.trim("status")),
        )
        .withColumn(
            "exported_at",
            F.col("exported_at").cast("timestamp"),
        )
        .withColumn("order_date", F.to_date("order_ts"))
        .withColumn(
            "order_month",
            F.date_format("order_ts", "yyyy-MM"),
        )
        .withColumn(
            "gross_line_value",
            (
                F.col("quantity") * F.col("unit_price_ghs")
            ).cast(MONEY),
        )
        .withColumn(
            "net_revenue_ghs",
            (
                F.col("gross_line_value")
                - F.col("discount_ghs")
            ).cast(MONEY),
        )
    )

    outcome = (
        F.when(
            F.col("order_ts").isNull(),
            "rejected_missing_timestamp",
        )
        .when(
            ~F.col("order_date").between(
                HISTORY_START,
                HISTORY_END,
            ),
            "outside_history_window",
        )
        .otherwise("accepted_export_version")
    )

    return (
        df
        .withColumn("outcome", outcome)
        .withColumn(
            "business_month",
            F.coalesce(
                F.col("order_month"),
                F.lit("UNASSIGNED"),
            ),
        )
        .join(
            F.broadcast(product_categories),
            "product_id",
            "left",
        )
    )


def build_order_history(sources, products, logger, cached):
    product_categories = products.select(
        "product_id",
        "category",
    )

    orders_all = union_frames([
        normalise_orders(
            sources["legacy_orders"],
            "legacy",
            product_categories,
        ),
        normalise_orders(
            sources["platform_orders"],
            "platform",
            product_categories,
        ),
    ])

    persist_and_count(
        orders_all,
        "All raw order rows (with outcomes)",
        cached,
        logger,
        StorageLevel.MEMORY_AND_DISK,
    )

    history = (
        orders_all
        .filter(
            F.col("outcome") == "accepted_export_version"
        )
        .select(*CURATED_ORDER_COLUMNS)
    )

    return orders_all, history


def build_current_orders(history, logger):
    """Select the latest export without arbitrarily resolving timestamp ties."""
    window = (
        Window
        .partitionBy(*ORDER_KEY)
        .orderBy(F.col("exported_at").desc())
    )

    current = (
        history
        .withColumn("_rank", F.rank().over(window))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )

    validate_unique(
        current,
        ORDER_KEY,
        "Current order lines (tie on exported_at between export versions)",
    )

    overlap = (
        current
        .filter(F.col("source_system") == "legacy")
        .select("order_id", "line_no")
        .join(
            current
            .filter(F.col("source_system") == "platform")
            .select("order_id", "line_no"),
            ["order_id", "line_no"],
            "left_semi",
        )
        .count()
    )

    logger.info(
        "CROSS_SYSTEM_ORDER_LINE_OVERLAP lines=%s",
        f"{overlap:,}",
    )

    return current


# ---------------------------------------------------------------------
# Finance corrections
# ---------------------------------------------------------------------

def prepare_finance(source):
    require_columns(
        source,
        [
            "order_id",
            "line_no",
            "correct_discount_ghs",
            "reason",
            "raised_on",
            "source_file",
        ],
        "finance corrections",
    )

    business = [
        "order_id",
        "line_no",
        "correct_discount_ghs",
        "reason",
        "raised_on",
    ]

    finance = (
        source
        .withColumn(
            "order_id",
            F.col("order_id").cast("string"),
        )
        .withColumn(
            "line_no",
            F.col("line_no").cast("int"),
        )
        .withColumn(
            "correct_discount_ghs",
            F.col("correct_discount_ghs").cast(MONEY),
        )
        .withColumn("reason", F.trim("reason"))
        .withColumn(
            "raised_on",
            F.to_date("raised_on"),
        )
        .withColumn(
            "finance_input_id",
            row_fingerprint(business),
        )
    )

    invalid = finance.filter(
        F.col("order_id").isNull()
        | F.col("line_no").isNull()
        | F.col("correct_discount_ghs").isNull()
        | F.col("reason").isNull()
        | F.col("raised_on").isNull()
    )

    if invalid.head(1):
        raise ValueError(
            "Finance corrections contain invalid required values"
        )

    conflicting = (
        finance
        .groupBy("order_id", "line_no")
        .agg(
            F.countDistinct("finance_input_id").alias("n")
        )
        .filter(F.col("n") > 1)
    )

    if conflicting.head(1):
        raise ValueError(
            "Finance has conflicting instructions for one order line"
        )

    return finance


def apply_finance_corrections(current_orders, finance):
    """Apply each distinct Finance instruction once and retain every input."""
    keys = [
        "order_id",
        "line_no",
    ]

    ranked = finance.withColumn(
        "instruction_number",
        F.row_number().over(
            Window
            .partitionBy("finance_input_id")
            .orderBy("source_file")
        ),
    )

    once = ranked.filter(
        F.col("instruction_number") == 1
    )

    platform = current_orders.filter(
        F.col("source_system") == "platform"
    )

    legacy = current_orders.filter(
        F.col("source_system") == "legacy"
    )

    corrections = once.select(
        *keys,
        F.col("correct_discount_ghs").alias("_correction"),
        F.col("reason").alias("_finance_reason"),
    )

    corrected_platform = (
        platform
        .join(
            F.broadcast(corrections),
            keys,
            "left",
        )
        .withColumn(
            "finance_corrected",
            F.col("_correction").isNotNull(),
        )
        .withColumn(
            "finance_reason",
            F.col("_finance_reason"),
        )
        .withColumn(
            "discount_ghs",
            (
                F.col("discount_ghs")
                + F.coalesce(
                    "_correction",
                    F.lit(0).cast(MONEY),
                )
            ).cast(MONEY),
        )
        .withColumn(
            "net_revenue_ghs",
            (
                F.col("gross_line_value")
                - F.col("discount_ghs")
            ).cast(MONEY),
        )
        .drop(
            "_correction",
            "_finance_reason",
        )
    )

    corrected_legacy = (
        legacy
        .withColumn(
            "finance_corrected",
            F.lit(False),
        )
        .withColumn(
            "finance_reason",
            F.lit(None).cast("string"),
        )
    )

    corrected = union_frames([
        corrected_legacy,
        corrected_platform,
    ])

    matched = (
        platform
        .select(
            *keys,
            F.col("order_month").alias("affected_order_month"),
        )
        .join(
            F.broadcast(
                ranked.select(*keys).distinct()
            ),
            keys,
            "inner",
        )
    )

    status = (
        F.when(
            F.col("affected_order_month").isNull(),
            "unmatched",
        )
        .when(
            F.col("instruction_number") > 1,
            "duplicate",
        )
        .otherwise("applied")
    )

    audit = (
        ranked
        .join(matched, keys, "left")
        .withColumn(
            "application_status",
            status,
        )
        .withColumn(
            "application_reason",
            F.try_element_at(
                F.create_map(
                    *[
                        F.lit(x)
                        for key in (
                            "applied",
                            "duplicate",
                            "unmatched",
                        )
                        for x in (key, OUTCOME_REASONS[key])
                    ]
                ),
                F.col("application_status"),
            ),
        )
        .withColumn(
            "affected_order_month",
            F.coalesce(
                "affected_order_month",
                F.lit("UNASSIGNED"),
            ),
        )
        .withColumn(
            "source_key",
            F.concat_ws(
                ":",
                "finance_input_id",
                F.col("instruction_number").cast("string"),
            ),
        )
    )

    return corrected, audit


# ---------------------------------------------------------------------
# Reconciliation and exceptions
# ---------------------------------------------------------------------

def build_reconciliation(
    events_all,
    orders_all,
    finance_audit,
    run_id,
):
    reasons = F.create_map(
        *[
            F.lit(x)
            for pair in OUTCOME_REASONS.items()
            for x in pair
        ]
    )

    def counts(
        df,
        name,
        outcome_col="outcome",
        month_col="business_month",
    ):
        return (
            df
            .groupBy(
                name.alias("source_name"),
                F.col(outcome_col).alias("outcome"),
                F.col(month_col).alias("business_month"),
            )
            .agg(
                F.count(F.lit(1)).alias("row_count")
            )
        )

    combined = union_frames([
        counts(
            events_all,
            F.concat(
                F.col("source_system"),
                F.lit("_clickstream"),
            ),
        ),
        counts(
            orders_all,
            F.concat(
                F.col("source_system"),
                F.lit("_orders"),
            ),
        ),
        counts(
            finance_audit,
            F.lit("finance_corrections"),
            outcome_col="application_status",
            month_col="affected_order_month",
        ),
    ])

    return (
        combined
        .withColumn(
            "reason",
            F.try_element_at(
                reasons,
                F.col("outcome"),
            ),
        )
        .withColumn("run_id", F.lit(run_id))
        .withColumn("built_at", F.current_timestamp())
    )


def build_exceptions(events_all, orders_all):
    reasons = F.create_map(
        *[
            F.lit(x)
            for pair in OUTCOME_REASONS.items()
            for x in pair
        ]
    )

    ev = (
        events_all
        .filter(F.col("outcome") != "accepted")
        .select(
            F.concat(
                F.col("source_system"),
                F.lit("_clickstream"),
            ).alias("source_name"),
            F.col("event_id").alias("source_key"),
            "outcome",
            F.col("source_file").alias("source_file"),
            "business_month",
        )
    )

    od = (
        orders_all
        .filter(
            F.col("outcome") != "accepted_export_version"
        )
        .select(
            F.concat(
                F.col("source_system"),
                F.lit("_orders"),
            ).alias("source_name"),
            F.concat_ws(
                ":",
                F.col("source_system"),
                F.col("order_id"),
                F.col("line_no").cast("string"),
                F.col("export_date").cast("string"),
                F.col("source_file"),
            ).alias("source_key"),
            "outcome",
            F.col("source_file").alias("source_file"),
            "business_month",
        )
    )

    return (
        union_frames([ev, od])
        .withColumn(
            "reason",
            F.try_element_at(
                reasons,
                F.col("outcome"),
            ),
        )
    )


def check_against_raw(
    sources,
    reconciliation,
    logger,
):
    """Compare outcome totals with independent raw source counts."""
    recon_totals = {
        row["source_name"]: row["total"]
        for row in (
            reconciliation
            .groupBy("source_name")
            .agg(
                F.sum("row_count").alias("total")
            )
            .collect()
        )
    }

    names = [
        "legacy_clickstream",
        "platform_clickstream",
        "legacy_orders",
        "platform_orders",
        "finance_corrections",
    ]

    problems = []

    for name in names:
        raw = sources[name].count()
        got = recon_totals.get(name, 0)

        logger.info(
            "RAW_VS_RECON source=%s raw=%s accounted=%s",
            name,
            f"{raw:,}",
            f"{got:,}",
        )

        if raw != got:
            problems.append(
                f"{name}: raw={raw:,} accounted={got:,}"
            )

    if problems:
        raise ValueError(
            "Reconciliation does not balance: "
            + "; ".join(problems)
        )

    return recon_totals


# ---------------------------------------------------------------------
# Promotion performance
# ---------------------------------------------------------------------

def build_promotion_performance(
    spark,
    promotions,
    events_all,
    corrected_orders,
    cached,
    logger,
):
    """Compare promotion windows with matched ordinary windows."""

    window_cols = [
        "promo_code",
        "category",
        "window_start",
        "window_end",
    ]

    actual_windows = promotions.select(
        "promo_code",
        "category",
        F.col("starts_at_local").alias("window_start"),
        F.col("ends_at_local").alias("window_end"),
    )

    last_second = F.expr(
        "ends_at_local - INTERVAL 1 SECOND"
    )

    active_dates = (
        promotions
        .select(
            F.explode(
                F.sequence(
                    F.to_date("starts_at_local"),
                    F.to_date(last_second),
                )
            ).alias("active_date")
        )
        .distinct()
    )

    calendar = spark.range(1).select(
        F.explode(
            F.sequence(
                F.to_date(F.lit(HISTORY_START)),
                F.to_date(F.lit(HISTORY_END)),
            )
        ).alias("candidate_date")
    )

    templates = promotions.select(
        "promo_code",
        "category",
        F.dayofweek("starts_at_local").alias("_weekday"),
        (
            F.col("starts_at_local")
            - F.date_trunc("day", "starts_at_local")
        ).alias("_offset"),
        (
            F.col("ends_at_local")
            - F.col("starts_at_local")
        ).alias("_duration"),
    )

    candidates = (
        templates
        .join(
            calendar,
            F.col("_weekday")
            == F.dayofweek("candidate_date"),
        )
        .join(
            F.broadcast(active_dates),
            F.col("candidate_date")
            == F.col("active_date"),
            "left_anti",
        )
        .withColumn(
            "window_start",
            F.col("candidate_date").cast("timestamp")
            + F.col("_offset"),
        )
        .withColumn(
            "window_end",
            F.col("window_start")
            + F.col("_duration"),
        )
        .filter(
            F.col("window_end")
            <= F.lit(HISTORY_END_EXCLUSIVE).cast("timestamp")
        )
        .select(
            *window_cols,
            "candidate_date",
        )
    )

    def with_join_dates(windows):
        return windows.withColumn(
            "join_date",
            F.explode(
                F.sequence(
                    F.to_date("window_start"),
                    F.to_date(
                        F.expr(
                            "window_end - INTERVAL 1 SECOND"
                        )
                    ),
                )
            ),
        )

    event_minutes = (
        events_all
        .filter(
            (F.col("outcome") == "accepted")
            & F.col("event_type").isin(METRIC_EVENT_TYPES)
        )
        .groupBy(
            "event_date",
            F.date_trunc(
                "minute",
                "event_ts",
            ).alias("event_minute"),
            "category",
        )
        .agg(
            F.sum(
                F.when(
                    F.col("event_type") == "page_view",
                    1,
                ).otherwise(0)
            ).alias("views"),
            F.sum(
                F.when(
                    F.col("event_type") == "cart_add",
                    1,
                ).otherwise(0)
            ).alias("cart_adds"),
            F.sum(
                F.when(
                    F.col("event_type") == "purchase",
                    1,
                ).otherwise(0)
            ).alias("purchases"),
        )
    )

    persist_and_count(
        event_minutes,
        "Event minute buckets",
        cached,
        logger,
        StorageLevel.MEMORY_AND_DISK,
    )

    def category_match(left, right):
        return (
            F.col(f"{right}.category") == "ALL"
        ) | (
            F.col(f"{left}.category")
            == F.col(f"{right}.category")
        )

    def event_metrics(windows, group_cols):
        w = with_join_dates(windows)

        return (
            event_minutes.alias("e")
            .join(
                F.broadcast(w).alias("w"),
                (
                    F.col("e.event_date")
                    == F.col("w.join_date")
                )
                & (
                    F.col("e.event_minute")
                    >= F.col("w.window_start")
                )
                & (
                    F.col("e.event_minute")
                    < F.col("w.window_end")
                )
                & category_match("e", "w"),
                "inner",
            )
            .groupBy(
                *[
                    F.col(f"w.{c}").alias(c)
                    for c in group_cols
                ]
            )
            .agg(
                F.sum("e.views").alias("views"),
                F.sum("e.cart_adds").alias("cart_adds"),
                F.sum("e.purchases").alias("purchases"),
            )
        )

    def order_metrics(windows, group_cols):
        w = with_join_dates(windows)

        return (
            corrected_orders
            .filter(F.col("status") != "cancelled")
            .alias("o")
            .join(
                F.broadcast(w).alias("w"),
                (
                    F.col("o.order_date")
                    == F.col("w.join_date")
                )
                & (
                    F.col("o.order_ts")
                    >= F.col("w.window_start")
                )
                & (
                    F.col("o.order_ts")
                    < F.col("w.window_end")
                )
                & category_match("o", "w"),
                "inner",
            )
            .groupBy(
                *[
                    F.col(f"w.{c}").alias(c)
                    for c in group_cols
                ]
            )
            .agg(
                F.countDistinct("o.order_id").alias("orders"),
                F.sum("o.net_revenue_ghs").alias(
                    "net_revenue_ghs"
                ),
            )
        )

    actual_events = (
        event_metrics(
            actual_windows,
            ["promo_code"],
        )
        .select(
            "promo_code",
            F.col("views").alias("promotion_views"),
            F.col("cart_adds").alias("promotion_cart_adds"),
            F.col("purchases").alias("promotion_purchases"),
        )
    )

    actual_orders = (
        order_metrics(
            actual_windows,
            ["promo_code"],
        )
        .select(
            "promo_code",
            F.col("orders").alias("promotion_orders"),
            F.col("net_revenue_ghs").alias(
                "promotion_net_revenue_ghs"
            ),
        )
    )

    per_window = [
        "promo_code",
        "candidate_date",
    ]

    baseline = (
        candidates
        .select(*per_window)
        .distinct()
        .join(
            event_metrics(candidates, per_window),
            per_window,
            "left",
        )
        .join(
            order_metrics(candidates, per_window),
            per_window,
            "left",
        )
        .fillna(
            0,
            subset=[
                "views",
                "cart_adds",
                "purchases",
                "orders",
                "net_revenue_ghs",
            ],
        )
        .groupBy("promo_code")
        .agg(
            F.count(F.lit(1)).alias(
                "comparable_window_count"
            ),
            F.avg("views").alias(
                "baseline_views_per_window"
            ),
            F.avg("cart_adds").alias(
                "baseline_cart_adds_per_window"
            ),
            F.avg("purchases").alias(
                "baseline_purchases_per_window"
            ),
            F.avg("orders").alias(
                "baseline_orders_per_window"
            ),
            F.avg("net_revenue_ghs").alias(
                "baseline_net_revenue_per_window"
            ),
        )
    )

    result = (
        promotions
        .select(
            "promo_code",
            "category",
            "starts_at_local",
            "ends_at_local",
        )
        .join(actual_events, "promo_code", "left")
        .join(actual_orders, "promo_code", "left")
        .join(baseline, "promo_code", "left")
        .fillna(
            0,
            subset=[
                "promotion_views",
                "promotion_cart_adds",
                "promotion_purchases",
                "promotion_orders",
                "promotion_net_revenue_ghs",
                "comparable_window_count",
            ],
        )
        .withColumn(
            "promotion_view_to_buy",
            F.when(
                F.col("promotion_views") > 0,
                F.round(
                    F.col("promotion_purchases")
                    / F.col("promotion_views"),
                    4,
                ),
            ),
        )
    )

    for metric, actual, base in [
        (
            "views",
            "promotion_views",
            "baseline_views_per_window",
        ),
        (
            "cart_adds",
            "promotion_cart_adds",
            "baseline_cart_adds_per_window",
        ),
        (
            "purchases",
            "promotion_purchases",
            "baseline_purchases_per_window",
        ),
        (
            "orders",
            "promotion_orders",
            "baseline_orders_per_window",
        ),
        (
            "net_revenue",
            "promotion_net_revenue_ghs",
            "baseline_net_revenue_per_window",
        ),
    ]:
        has_base = F.col("comparable_window_count") > 0

        result = (
            result
            .withColumn(
                f"{metric}_difference",
                F.when(
                    has_base,
                    F.col(actual) - F.col(base),
                ),
            )
            .withColumn(
                f"{metric}_lift_pct",
                F.when(
                    has_base & (F.col(base) != 0),
                    F.round(
                        (
                            F.col(actual) - F.col(base)
                        ) / F.col(base) * 100,
                        1,
                    ),
                ),
            )
        )

    return result


# ---------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------

def main():
    with run_log(
        "04_build_curated_tables",
        dataset=str(DATA_DIR),
    ) as logger:

        spark = build_spark_session(
            "KloudKart-05A-Job04-CuratedTables"
        )

        cached = []
        job_started = time.perf_counter()

        try:
            logger.info(
                "DATASET_DIR=%s",
                DATA_DIR,
            )

            with timed(logger, "read sources"):
                sources = load_sources(spark)

                products = build_products(
                    sources["products"]
                )

                promotions = build_promotions(
                    sources["promotions"]
                )

            with timed(logger, "clickstream"):
                events_all, events_curated = build_events(
                    sources,
                    products,
                    logger,
                    cached,
                )

            with timed(logger, "orders and Finance"):
                orders_all, order_history = build_order_history(
                    sources,
                    products,
                    logger,
                    cached,
                )

                current = build_current_orders(
                    order_history,
                    logger,
                )

                finance = prepare_finance(
                    sources["finance_corrections"]
                )

                corrected, finance_audit = apply_finance_corrections(
                    current,
                    finance,
                )

                history_rows = order_history.count()

                current_rows = persist_and_count(
                    corrected,
                    "Corrected current order lines",
                    cached,
                    logger,
                    StorageLevel.MEMORY_AND_DISK,
                )

                finance_rows = persist_and_count(
                    finance_audit,
                    "Finance audit rows",
                    cached,
                    logger,
                    StorageLevel.MEMORY_AND_DISK,
                )

                logger.info(
                    "ORDER_VERSIONS history=%s current=%s superseded=%s",
                    f"{history_rows:,}",
                    f"{current_rows:,}",
                    f"{history_rows - current_rows:,}",
                )

                for row in (
                    finance_audit
                    .groupBy("application_status")
                    .count()
                    .collect()
                ):
                    logger.info(
                        "FINANCE_OUTCOME %s %s",
                        row["application_status"],
                        row["count"],
                    )

            with timed(logger, "reconciliation"):
                run_id = getattr(
                    logger,
                    "run_id",
                    "unknown",
                )

                reconciliation = build_reconciliation(
                    events_all,
                    orders_all,
                    finance_audit,
                    run_id,
                )

                reconciliation_rows = persist_and_count(
                    reconciliation,
                    "Reconciliation count rows",
                    cached,
                    logger,
                    StorageLevel.MEMORY_AND_DISK,
                )

                check_against_raw(
                    sources,
                    reconciliation,
                    logger,
                )

                exceptions = build_exceptions(
                    events_all,
                    orders_all,
                )

                exception_rows = persist_and_count(
                    exceptions,
                    "Source exception rows",
                    cached,
                    logger,
                    StorageLevel.DISK_ONLY,
                )

            with timed(logger, "promotion performance"):
                performance = build_promotion_performance(
                    spark,
                    promotions,
                    events_all,
                    corrected,
                    cached,
                    logger,
                )

                performance_rows = persist_and_count(
                    performance,
                    "Promotion performance rows",
                    cached,
                    logger,
                    StorageLevel.MEMORY_AND_DISK,
                )

            accepted_events = (
                reconciliation
                .filter(F.col("outcome") == "accepted")
                .agg(F.sum("row_count"))
                .first()[0]
                or 0
            )

            product_rows = products.count()
            promotion_rows = promotions.count()

            logger.info(
                "CURATED_EXPECTED_ROWS clickstream=%s "
                "order_history=%s corrected_orders=%s "
                "finance_audit=%s products=%s promotions=%s "
                "reconciliation_counts=%s exceptions=%s "
                "promotion_performance=%s",
                f"{accepted_events:,}",
                f"{history_rows:,}",
                f"{current_rows:,}",
                f"{finance_rows:,}",
                f"{product_rows:,}",
                f"{promotion_rows:,}",
                f"{reconciliation_rows:,}",
                f"{exception_rows:,}",
                f"{performance_rows:,}",
            )

            with timed(logger, "write iceberg tables"):
                spark.sql(
                    f"CREATE NAMESPACE IF NOT EXISTS "
                    f"{CATALOG}.{NAMESPACE}"
                )

                evolve_finance_audit_schema(spark)

                plan = [
                    (
                        events_curated,
                        "fact_clickstream_event",
                        "event_month",
                        accepted_events,
                    ),
                    (
                        order_history,
                        "fact_order_line_original",
                        "order_month",
                        history_rows,
                    ),
                    (
                        corrected,
                        "fact_order_line_corrected",
                        "order_month",
                        current_rows,
                    ),
                    (
                        finance_audit,
                        "finance_correction_audit",
                        "affected_order_month",
                        finance_rows,
                    ),
                    (
                        products,
                        "dim_product",
                        None,
                        product_rows,
                    ),
                    (
                        promotions,
                        "dim_promotion",
                        None,
                        promotion_rows,
                    ),
                    (
                        reconciliation,
                        "source_reconciliation_counts",
                        "business_month",
                        reconciliation_rows,
                    ),
                    (
                        exceptions,
                        "source_exceptions",
                        "business_month",
                        exception_rows,
                    ),
                    (
                        performance,
                        "fact_promotion_performance",
                        None,
                        performance_rows,
                    ),
                ]

                for df, name, partition, expected in plan:
                    table = TABLES[name]

                    with timed(
                        logger,
                        f"write {name}",
                    ):
                        if (
                            name == "finance_correction_audit"
                            and spark.catalog.tableExists(table)
                        ):
                            target_columns = spark.table(table).columns

                            if set(target_columns) != set(df.columns):
                                raise ValueError(
                                    "Finance audit schema still differs "
                                    "from the Iceberg table. "
                                    f"Table={target_columns}; "
                                    f"DataFrame={df.columns}"
                                )

                            df = df.select(*target_columns)

                        write_iceberg(
                            df,
                            table,
                            partition,
                        )

                    verify_written(
                        spark,
                        table,
                        expected,
                        logger,
                    )

            logger.info(
                "JOB_SECONDS=%.1f",
                time.perf_counter() - job_started,
            )

            logger.info("STATUS=SUCCESS")

        except Exception as error:
            logger.exception(
                "STATUS=FAILED ERROR=%s: %s",
                type(error).__name__,
                error,
            )
            raise

        finally:
            for df in cached:
                try:
                    df.unpersist(blocking=True)
                except Exception:
                    pass

            stop_spark_session(spark)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(
            f"JOB FAILED: {type(error).__name__}: {error}",
            file=sys.stderr,
        )
        sys.exit(1)
