"""Explicit source schemas and contracts for the Kloud Kart pipeline."""

from pyspark.sql import types as T


# ---------------------------------------------------------------------
# Explicit Spark source schemas
# ---------------------------------------------------------------------

PRODUCTS_SCHEMA = T.StructType([
    T.StructField("product_id", T.IntegerType(), True),
    T.StructField("product_name", T.StringType(), True),
    T.StructField("category", T.StringType(), True),
    T.StructField("subcategory", T.StringType(), True),
    T.StructField("brand", T.StringType(), True),
    T.StructField("list_price_ghs", T.DecimalType(12, 2), True),
    T.StructField("launched_on", T.DateType(), True),
])


LEGACY_CLICKSTREAM_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType(), True),
    T.StructField("session_id", T.StringType(), True),
    T.StructField("customer_id", T.LongType(), True),
    T.StructField("product_id", T.IntegerType(), True),
    T.StructField("event_type", T.StringType(), True),
    T.StructField("event_ts", T.TimestampNTZType(), True),
    T.StructField("price_ghs", T.DoubleType(), True),
    T.StructField("device", T.StringType(), True),
    T.StructField("city", T.StringType(), True),
    T.StructField("referrer", T.StringType(), True),
    T.StructField("order_id", T.StringType(), True),
])


PLATFORM_CLICKSTREAM_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType(), True),
    T.StructField("session_id", T.StringType(), True),
    T.StructField("customer_id", T.LongType(), True),
    T.StructField("product_id", T.IntegerType(), True),
    T.StructField("event_type", T.StringType(), True),
    T.StructField("event_ts", T.TimestampType(), True),
    T.StructField("price_pesewas", T.LongType(), True),
    T.StructField("device", T.StringType(), True),
    T.StructField("city", T.StringType(), True),
    T.StructField("referrer", T.StringType(), True),
    T.StructField("order_id", T.StringType(), True),
    T.StructField("app_version", T.StringType(), True),
])


LEGACY_ORDERS_SCHEMA = T.StructType([
    T.StructField("order_id", T.StringType(), True),
    T.StructField("line_no", T.IntegerType(), True),
    T.StructField("customer_id", T.LongType(), True),
    T.StructField("product_id", T.IntegerType(), True),
    T.StructField("quantity", T.IntegerType(), True),
    T.StructField("unit_price_ghs", T.DecimalType(12, 2), True),
    T.StructField("discount_ghs", T.DecimalType(12, 2), True),
    T.StructField("promo_code", T.StringType(), True),
    T.StructField("order_ts", T.TimestampNTZType(), True),
    T.StructField("channel", T.StringType(), True),
    T.StructField("city", T.StringType(), True),
    T.StructField("status", T.StringType(), True),
    T.StructField("exported_at", T.TimestampNTZType(), True),
])


PLATFORM_ORDERS_SCHEMA = T.StructType([
    T.StructField("order_id", T.StringType(), True),
    T.StructField("line_no", T.IntegerType(), True),
    T.StructField("customer_id", T.StringType(), True),
    T.StructField("product_id", T.IntegerType(), True),
    T.StructField("quantity", T.IntegerType(), True),
    T.StructField("unit_price_ghs", T.DecimalType(12, 2), True),
    T.StructField("discount_ghs", T.DecimalType(12, 2), True),
    T.StructField("promo_code", T.StringType(), True),
    T.StructField("order_ts", T.TimestampNTZType(), True),
    T.StructField("channel", T.StringType(), True),
    T.StructField("city", T.StringType(), True),
    T.StructField("status", T.StringType(), True),
    T.StructField("exported_at", T.TimestampNTZType(), True),
])


PROMOTIONS_SCHEMA = T.StructType([
    T.StructField("promo_code", T.StringType(), True),
    T.StructField("promo_name", T.StringType(), True),
    T.StructField("category", T.StringType(), True),
    T.StructField("hero_product_id", T.StringType(), True),
    T.StructField("discount_pct", T.StringType(), True),
    T.StructField("starts_at_local", T.StringType(), True),
    T.StructField("ends_at_local", T.StringType(), True),
])


FINANCE_CORRECTIONS_SCHEMA = T.StructType([
    T.StructField("order_id", T.StringType(), True),
    T.StructField("line_no", T.StringType(), True),
    T.StructField("correct_discount_ghs", T.StringType(), True),
    T.StructField("reason", T.StringType(), True),
    T.StructField("raised_on", T.StringType(), True),
])


# ---------------------------------------------------------------------
# One source of truth for named Spark schemas
# ---------------------------------------------------------------------

SCHEMAS = {
    "products": PRODUCTS_SCHEMA,
    "clickstream_legacy": LEGACY_CLICKSTREAM_SCHEMA,
    "clickstream_platform": PLATFORM_CLICKSTREAM_SCHEMA,
    "orders_legacy": LEGACY_ORDERS_SCHEMA,
    "orders_platform": PLATFORM_ORDERS_SCHEMA,
    "promotions": PROMOTIONS_SCHEMA,
    "finance_corrections": FINANCE_CORRECTIONS_SCHEMA,
}


# ---------------------------------------------------------------------
# Mapping between Spark types and PyArrow Parquet footer types
# ---------------------------------------------------------------------

FOOTER_TYPES = {
    "string": "string",
    "int": "int32",
    "bigint": "int64",
    "double": "double",
    "decimal(12,2)": "decimal128(12, 2)",
    "timestamp_ntz": "timestamp[us]",
    "timestamp": "timestamp[us, tz=UTC]",
    "date": "date32[day]",
}


def _contract_columns(schema):
    """Build ordered contract metadata from a Spark schema."""

    columns = []

    for field in schema.fields:
        spark_type = field.dataType.simpleString()

        if spark_type not in FOOTER_TYPES:
            raise ValueError(
                f"Unsupported contract type for {field.name}: "
                f"{spark_type}"
            )

        columns.append((
            field.name,
            FOOTER_TYPES[spark_type],
            spark_type,
        ))

    return columns


SOURCE_CONTRACTS = {
    name: _contract_columns(schema)
    for name, schema in SCHEMAS.items()
}


def spark_schema(contract_name):
    """Return the explicit Spark schema for a source contract."""

    try:
        return SCHEMAS[contract_name]
    except KeyError:
        raise KeyError(
            f"Unknown source contract: {contract_name}"
        ) from None


def footer_types(contract_name):
    """Return ordered column names and PyArrow types for a contract."""

    try:
        columns = SOURCE_CONTRACTS[contract_name]
    except KeyError:
        raise KeyError(
            f"Unknown source contract: {contract_name}"
        ) from None

    return {
        name: footer_type
        for name, footer_type, _ in columns
    }
