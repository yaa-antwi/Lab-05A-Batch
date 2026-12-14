"""Stage 3 profiling: measure what is actually in the raw Kloud Kart exports.

Read-only. Prints Markdown to standard output (save it as evidence) and writes
a run log (run ID, inputs, timing, STATUS) to work/logs/.

This job gathers evidence. It does not decide what is a real problem and what
is a legitimate business event. That judgement is made by a person, in
docs/data_findings.md, using the numbers printed here.

Usage (inside the spark container; the data folder defaults to DATASET_DIR or the full history):
    python /home/jovyan/work/jobs/01_profile_source_data.py [data folder] > profile.md
To run only some sections, give the folder first and then the section names:
    python .../01_profile_source_data.py <folder> profile_duplicates profile_timestamps
"""
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # so `common` can be imported

from pyspark.sql import functions as F

from common.config import DATA_DIR
from common.run_logging import run_log
from common.schemas import spark_schema
from common.source_readers import read_all_sources
from common.spark_session import build_spark_session

# A shortened source path, so a finding can be traced to the exact file.
SHORT_PATH = "regexp_extract(source_file, '((clickstream|orders|reference|corrections)/.*)$', 1)"


# ---------------------------------------------------------------- printing
def escape_cell(value):
    return str(value).replace("|", "\\|").replace("\n", " ")


def show(spark, title, sql_text, note=None, max_rows=40):
    """Run one query and print its result as a Markdown table."""
    result = spark.sql(sql_text)
    rows = result.limit(max_rows + 1).collect()
    print(f"\n### {title}\n")
    if note:
        print(f"{note}\n")
    if not rows:
        print("_No rows._")
        return
    print("| " + " | ".join(result.columns) + " |")
    print("|" + "---|" * len(result.columns))
    for row in rows[:max_rows]:
        print("| " + " | ".join(escape_cell(value) for value in row) + " |")
    if len(rows) > max_rows:
        print(f"\n_Only the first {max_rows} rows are shown._")


def section(title):
    print(f"\n## {title}")


# ----------------------------------------------------------------- loading
# The profile's view names, matched to the datasets that read_all_sources returns.
VIEW_FOR_DATASET = {
    "legacy_clickstream": "clickstream_legacy",
    "platform_clickstream": "clickstream_platform",
    "legacy_orders": "orders_legacy",
    "platform_orders": "orders_platform",
    "products": "products",
    "promotions": "promotions_raw",
    "finance_corrections": "corrections_raw",
}
CONTRACT_FOR_VIEW = {"clickstream_legacy": "clickstream_legacy", "clickstream_platform": "clickstream_platform",
                     "orders_legacy": "orders_legacy", "orders_platform": "orders_platform"}


def register_source_views(spark, data_folder, logger):
    """Read every source with the shared readers and register one SQL view per source."""
    datasets = read_all_sources(spark, data_folder)
    for dataset_name, view_name in VIEW_FOR_DATASET.items():
        if dataset_name in datasets:
            dataframe = datasets[dataset_name]
        else:  # one order layout may legitimately have no files: keep the view, with no rows
            dataframe = spark.createDataFrame([], spark_schema(CONTRACT_FOR_VIEW[view_name])) \
                .withColumn("source_file", F.lit(None).cast("string"))
            logger.info(f"INPUT view={view_name} has no files")
        dataframe.createOrReplaceTempView(view_name)
        logger.info(f"INPUT view={view_name} data_folder={data_folder}")

    # Two combined views, so cross-layout questions can be asked in one query.
    # Column meanings are kept raw. Only types are lined up so rows can be stacked.
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW events_all AS
        SELECT 'legacy' AS layout, source_file, event_id, session_id, customer_id, product_id,
               event_type, CAST(event_ts AS TIMESTAMP) AS event_ts, order_id,
               price_ghs AS price_ghs_equivalent, device, city, referrer
        FROM clickstream_legacy
        UNION ALL
        SELECT 'platform', source_file, event_id, session_id, customer_id, product_id,
               event_type, CAST(event_ts AS TIMESTAMP), order_id,
               price_pesewas / 100.0, device, city, referrer
        FROM clickstream_platform""")
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW orders_all AS
        SELECT 'legacy' AS layout, source_file, order_id, line_no,
               CAST(customer_id AS STRING) AS customer_id_text, product_id, quantity,
               unit_price_ghs, discount_ghs, promo_code, order_ts, channel, city, status, exported_at
        FROM orders_legacy
        UNION ALL
        SELECT 'platform', source_file, order_id, line_no, customer_id, product_id, quantity,
               unit_price_ghs, discount_ghs, promo_code, order_ts, channel, city, status, exported_at
        FROM orders_platform""")


# ---------------------------------------------------------------- sections
def profile_inventory(spark):
    section("1. Inventory: files and rows per source")
    show(spark, "Rows and files per source", """
        SELECT 'clickstream_legacy' AS source, COUNT(*) AS row_count, COUNT(DISTINCT source_file) AS file_count FROM clickstream_legacy
        UNION ALL SELECT 'clickstream_platform', COUNT(*), COUNT(DISTINCT source_file) FROM clickstream_platform
        UNION ALL SELECT 'orders_legacy', COUNT(*), COUNT(DISTINCT source_file) FROM orders_legacy
        UNION ALL SELECT 'orders_platform', COUNT(*), COUNT(DISTINCT source_file) FROM orders_platform
        UNION ALL SELECT 'products', COUNT(*), COUNT(DISTINCT source_file) FROM products
        UNION ALL SELECT 'promotions_raw', COUNT(*), COUNT(DISTINCT source_file) FROM promotions_raw
        UNION ALL SELECT 'corrections_raw', COUNT(*), COUNT(DISTINCT source_file) FROM corrections_raw""")
    show(spark, "Rows per file (file-layout evidence)", """
        SELECT layout, COUNT(*) AS file_count, SUM(rows_in_file) AS total_rows,
               MIN(rows_in_file) AS min_rows, percentile_approx(rows_in_file, 0.5) AS median_rows,
               MAX(rows_in_file) AS max_rows,
               SUM(CASE WHEN rows_in_file < 10000 THEN 1 ELSE 0 END) AS files_under_10k_rows
        FROM (SELECT 'clickstream_' || layout AS layout, source_file, COUNT(*) AS rows_in_file
              FROM events_all GROUP BY 1, 2
              UNION ALL
              SELECT 'orders_' || layout, source_file, COUNT(*) FROM orders_all GROUP BY 1, 2)
        GROUP BY layout ORDER BY layout""")


def profile_missing_values(spark):
    section("2. Missing values")
    for view_name in ["clickstream_legacy", "clickstream_platform", "orders_legacy",
                      "orders_platform", "products", "promotions_raw", "corrections_raw"]:
        dataframe = spark.table(view_name)
        data_columns = [name for name in dataframe.columns if name != "source_file"]
        totals = dataframe.agg(
            F.count(F.lit(1)).alias("total_rows"),
            *[F.sum(F.col(name).isNull().cast("int")).alias(name) for name in data_columns]
        ).collect()[0]
        print(f"\n### Null counts: {view_name} ({totals['total_rows']:,} rows)\n")
        print("| column | null_count | null_share |\n|---|---|---|")
        for name in data_columns:
            null_count = totals[name] or 0
            share = null_count / totals["total_rows"] if totals["total_rows"] else 0
            print(f"| {name} | {null_count:,} | {share:.4%} |")


def profile_categories(spark):
    section("3. Categories and spellings")
    for view_name, column_name in [("events_all", "event_type"), ("events_all", "device"),
                                   ("events_all", "referrer"), ("events_all", "city"),
                                   ("orders_all", "status"), ("orders_all", "channel"),
                                   ("orders_all", "city"), ("orders_all", "promo_code"),
                                   ("products", "category"), ("promotions_raw", "category")]:
        group_columns = "layout, " if view_name.endswith("_all") else ""
        show(spark, f"Values of {view_name}.{column_name}, shown in [brackets] to expose spaces", f"""
            SELECT {group_columns}CONCAT('[', {column_name}, ']') AS raw_value, COUNT(*) AS row_count
            FROM {view_name} GROUP BY {group_columns}{column_name} ORDER BY row_count DESC""",
             max_rows=30)
    show(spark, "Spelling variants: distinct raw values versus distinct after trim and lower-case", """
        SELECT 'events.event_type' AS column_checked, COUNT(DISTINCT event_type) AS raw_distinct,
               COUNT(DISTINCT lower(trim(event_type))) AS normalised_distinct FROM events_all
        UNION ALL SELECT 'events.device', COUNT(DISTINCT device), COUNT(DISTINCT lower(trim(device))) FROM events_all
        UNION ALL SELECT 'events.referrer', COUNT(DISTINCT referrer), COUNT(DISTINCT lower(trim(referrer))) FROM events_all
        UNION ALL SELECT 'events.city', COUNT(DISTINCT city), COUNT(DISTINCT lower(trim(city))) FROM events_all
        UNION ALL SELECT 'orders.status', COUNT(DISTINCT status), COUNT(DISTINCT lower(trim(status))) FROM orders_all
        UNION ALL SELECT 'orders.channel', COUNT(DISTINCT channel), COUNT(DISTINCT lower(trim(channel))) FROM orders_all
        UNION ALL SELECT 'orders.city', COUNT(DISTINCT city), COUNT(DISTINCT lower(trim(city))) FROM orders_all
        UNION ALL SELECT 'orders.promo_code', COUNT(DISTINCT promo_code), COUNT(DISTINCT lower(trim(promo_code))) FROM orders_all""")


def profile_duplicates(spark):
    section("4. Duplicates")
    show(spark, "Events: rows versus distinct event_id", """
        SELECT COUNT(*) AS row_count, COUNT(DISTINCT event_id) AS distinct_event_ids,
               COUNT(*) - COUNT(DISTINCT event_id) AS surplus_rows FROM events_all""")
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW duplicated_event_keys AS
        SELECT event_id, COUNT(*) AS copies, COUNT(DISTINCT source_file) AS files,
               COUNT(DISTINCT xxhash64(session_id, customer_id, product_id, event_type, event_ts,
                                       order_id, price_ghs_equivalent, device, city, referrer)) AS distinct_versions,
               collect_set(layout) AS layouts, collect_set(""" + SHORT_PATH + """) AS source_files
        FROM events_all GROUP BY event_id HAVING COUNT(*) > 1""")
    show(spark, "Events: duplicated event_ids by number of copies and whether the copies differ", """
        SELECT copies, distinct_versions, COUNT(*) AS event_id_count, SUM(copies - 1) AS surplus_rows
        FROM duplicated_event_keys GROUP BY copies, distinct_versions ORDER BY copies, distinct_versions""")
    show(spark, "Events: the source files that hold the duplicated copies", """
        SELECT file_list, COUNT(*) AS event_id_count FROM (
            SELECT concat_ws(' + ', sort_array(source_files)) AS file_list FROM duplicated_event_keys)
        GROUP BY file_list ORDER BY event_id_count DESC""", max_rows=10)
    show(spark, "Events: five example duplicated event_ids (for tracing)", """
        SELECT event_id, copies, distinct_versions, concat_ws(' + ', sort_array(source_files)) AS source_files
        FROM duplicated_event_keys ORDER BY event_id LIMIT 5""")

    show(spark, "Order lines: rows versus distinct (order_id, line_no)", """
        SELECT COUNT(*) AS row_count, COUNT(DISTINCT order_id, line_no) AS distinct_keys,
               COUNT(*) - COUNT(DISTINCT order_id, line_no) AS surplus_rows FROM orders_all""")
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW duplicated_order_keys AS
        SELECT order_id, line_no, COUNT(*) AS copies,
               COUNT(DISTINCT xxhash64(status)) > 1 AS status_differs,
               COUNT(DISTINCT xxhash64(discount_ghs)) > 1 AS discount_differs,
               COUNT(DISTINCT xxhash64(order_ts)) > 1 AS order_ts_differs,
               COUNT(DISTINCT xxhash64(quantity)) > 1 AS quantity_differs,
               COUNT(DISTINCT xxhash64(unit_price_ghs)) > 1 AS unit_price_differs,
               COUNT(DISTINCT xxhash64(customer_id_text)) > 1 AS customer_id_text_differs,
               COUNT(DISTINCT xxhash64(product_id)) > 1 AS product_id_differs,
               collect_set(""" + SHORT_PATH + """) AS source_files
        FROM orders_all GROUP BY order_id, line_no HAVING COUNT(*) > 1""")
    show(spark, "Order lines: which columns differ between copies of the same key", """
        SELECT COUNT(*) AS duplicated_keys, SUM(copies - 1) AS surplus_rows,
               SUM(CAST(status_differs AS INT)) AS status_differs,
               SUM(CAST(discount_differs AS INT)) AS discount_differs,
               SUM(CAST(order_ts_differs AS INT)) AS order_ts_differs,
               SUM(CAST(quantity_differs AS INT)) AS quantity_differs,
               SUM(CAST(unit_price_differs AS INT)) AS unit_price_differs,
               SUM(CAST(customer_id_text_differs AS INT)) AS customer_id_text_differs,
               SUM(CAST(product_id_differs AS INT)) AS product_id_differs
        FROM duplicated_order_keys""")
    show(spark, "Order lines: duplicated keys by month of the first order_ts and export folders involved", """
        SELECT order_month, file_pair, COUNT(*) AS key_count FROM (
            SELECT date_format(min(o.order_ts), 'yyyy-MM') AS order_month,
                   concat_ws(' + ', sort_array(d.source_files)) AS file_pair
            FROM duplicated_order_keys d JOIN orders_all o USING (order_id, line_no)
            GROUP BY d.order_id, d.line_no, d.source_files)
        GROUP BY order_month, file_pair ORDER BY key_count DESC""", max_rows=15)
    show(spark, "Order lines: five example duplicated keys (for tracing)", """
        SELECT order_id, line_no, copies, status_differs, discount_differs, order_ts_differs,
               concat_ws(' + ', sort_array(source_files)) AS source_files
        FROM duplicated_order_keys ORDER BY order_id, line_no LIMIT 5""")


def profile_identifiers(spark):
    section("5. Identifiers")
    show(spark, "Event customer_id: null, zero and negative values by layout", """
        SELECT layout, COUNT(*) AS row_count,
               SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) AS null_customer,
               SUM(CASE WHEN customer_id = 0 THEN 1 ELSE 0 END) AS zero_customer,
               SUM(CASE WHEN customer_id < 0 THEN 1 ELSE 0 END) AS negative_customer,
               MIN(customer_id) AS min_customer, MAX(customer_id) AS max_customer
        FROM events_all GROUP BY layout ORDER BY layout""")
    show(spark, "Order customer_id format by layout", """
        SELECT layout,
               SUM(CASE WHEN customer_id_text RLIKE '^[0-9]+$' THEN 1 ELSE 0 END) AS digits_only,
               SUM(CASE WHEN customer_id_text RLIKE '^C[0-9]{7}$' THEN 1 ELSE 0 END) AS letter_C_plus_7_digits,
               SUM(CASE WHEN NOT (customer_id_text RLIKE '^[0-9]+$' OR customer_id_text RLIKE '^C[0-9]{7}$')
                        THEN 1 ELSE 0 END) AS other_format,
               MIN(customer_id_text) AS smallest_text, MAX(customer_id_text) AS largest_text
        FROM orders_all GROUP BY layout ORDER BY layout""")
    show(spark, "Order and event id formats", """
        SELECT 'orders.order_id not KK-digits' AS check_name, COUNT(*) AS row_count FROM orders_all WHERE NOT order_id RLIKE '^KK-[0-9]+$'
        UNION ALL SELECT 'events.order_id present but not KK-digits', COUNT(*) FROM events_all WHERE order_id IS NOT NULL AND NOT order_id RLIKE '^KK-[0-9]+$'
        UNION ALL SELECT 'corrections.order_id not KK-digits', COUNT(*) FROM corrections_raw WHERE NOT order_id RLIKE '^KK-[0-9]+$'
        UNION ALL SELECT 'events.event_id not letters+digits', COUNT(*) FROM events_all WHERE NOT event_id RLIKE '^[A-Za-z]+[0-9]+$'
        UNION ALL SELECT 'events.session_id not letters/dash+digits', COUNT(*) FROM events_all WHERE NOT session_id RLIKE '^[A-Za-z-]+[0-9]+$'""")
    show(spark, "Do order customers exist in the event data after removing the platform's letter and zero padding?", """
        WITH order_customers AS (
            SELECT DISTINCT try_cast(regexp_replace(customer_id_text, '^C', '') AS BIGINT) AS customer_number FROM orders_all),
        event_customers AS (SELECT DISTINCT customer_id AS customer_number FROM events_all WHERE customer_id > 0)
        SELECT (SELECT COUNT(*) FROM order_customers) AS distinct_order_customers,
               (SELECT COUNT(*) FROM order_customers WHERE customer_number IS NULL) AS unparseable_order_customers,
               (SELECT COUNT(*) FROM order_customers o LEFT ANTI JOIN event_customers e USING (customer_number)) AS order_customers_not_in_events""")


def profile_timestamps(spark):
    section("6. Timestamps and arrival")
    show(spark, "Time range per source (session time zone is UTC)", """
        SELECT 'events.event_ts ' || layout AS column_checked, CAST(MIN(event_ts) AS STRING) AS earliest,
               CAST(MAX(event_ts) AS STRING) AS latest,
               SUM(CASE WHEN event_ts < TIMESTAMP '2024-10-01 00:00:00' OR event_ts >= TIMESTAMP '2026-10-01 00:00:00' THEN 1 ELSE 0 END) AS outside_stated_history
        FROM events_all GROUP BY layout
        UNION ALL SELECT 'orders.order_ts ' || layout, CAST(MIN(order_ts) AS STRING), CAST(MAX(order_ts) AS STRING),
               SUM(CASE WHEN order_ts < TIMESTAMP '2024-10-01 00:00:00' OR order_ts >= TIMESTAMP '2026-10-01 00:00:00' THEN 1 ELSE 0 END)
        FROM orders_all GROUP BY layout
        UNION ALL SELECT 'orders.exported_at ' || layout, CAST(MIN(exported_at) AS STRING), CAST(MAX(exported_at) AS STRING), NULL
        FROM orders_all GROUP BY layout""")
    show(spark, "Rows per month by layout (spot gaps and jumps)", """
        SELECT month, SUM(legacy_events) AS legacy_events, SUM(platform_events) AS platform_events,
               SUM(legacy_order_lines) AS legacy_order_lines, SUM(platform_order_lines) AS platform_order_lines
        FROM (SELECT date_format(event_ts, 'yyyy-MM') AS month,
                     SUM(CASE WHEN layout = 'legacy' THEN 1 ELSE 0 END) AS legacy_events,
                     SUM(CASE WHEN layout = 'platform' THEN 1 ELSE 0 END) AS platform_events,
                     0 AS legacy_order_lines, 0 AS platform_order_lines FROM events_all GROUP BY 1
              UNION ALL
              SELECT date_format(order_ts, 'yyyy-MM'), 0, 0,
                     SUM(CASE WHEN layout = 'legacy' THEN 1 ELSE 0 END),
                     SUM(CASE WHEN layout = 'platform' THEN 1 ELSE 0 END) FROM orders_all GROUP BY 1)
        GROUP BY month ORDER BY month""", max_rows=30)
    show(spark, "Calendar days with no events and no order lines", """
        WITH bounds AS (SELECT CAST(MIN(event_ts) AS DATE) AS first_day, CAST(MAX(event_ts) AS DATE) AS last_day FROM events_all),
        all_days AS (SELECT explode(sequence(first_day, last_day)) AS day FROM bounds),
        event_days AS (SELECT DISTINCT CAST(event_ts AS DATE) AS day FROM events_all),
        order_days AS (SELECT DISTINCT CAST(order_ts AS DATE) AS day FROM orders_all)
        SELECT a.day, e.day IS NOT NULL AS has_events, o.day IS NOT NULL AS has_order_lines
        FROM all_days a LEFT JOIN event_days e USING (day) LEFT JOIN order_days o USING (day)
        WHERE e.day IS NULL OR o.day IS NULL ORDER BY a.day""")
    show(spark, "Platform events: days between event date and the ingest_date folder that holds them", """
        SELECT CASE WHEN lag_days < 0 THEN 'before event' WHEN lag_days >= 5 THEN '5+' ELSE CAST(lag_days AS STRING) END AS lag_days_bucket,
               COUNT(*) AS row_count FROM (
            SELECT datediff(to_date(regexp_extract(source_file, 'ingest_date=([0-9-]+)', 1)), CAST(event_ts AS DATE)) AS lag_days
            FROM events_all WHERE layout = 'platform')
        GROUP BY 1 ORDER BY 1""")
    show(spark, "Legacy events: how many sit in a month folder that differs from their own event month", """
        SELECT SUM(CASE WHEN folder_month = date_format(event_ts, 'yyyy-MM') THEN 0 ELSE 1 END) AS in_other_month_folder,
               COUNT(*) AS legacy_rows FROM (
            SELECT event_ts, concat(regexp_extract(source_file, 'year=([0-9]+)', 1), '-', regexp_extract(source_file, 'month=([0-9]+)', 1)) AS folder_month
            FROM events_all WHERE layout = 'legacy')""")
    show(spark, "Order lines: status by export folder (does status change between exports?)", """
        SELECT regexp_extract(source_file, 'export_date=([0-9-]+)', 1) AS export_date, status, COUNT(*) AS row_count
        FROM orders_all GROUP BY 1, 2 ORDER BY 1, 2""", max_rows=60)


def profile_values(spark):
    section("7. Numeric and business values")
    show(spark, "Order line value checks", """
        SELECT COUNT(*) AS row_count,
               SUM(CASE WHEN quantity <= 0 THEN 1 ELSE 0 END) AS quantity_zero_or_negative,
               MAX(quantity) AS max_quantity, percentile_approx(quantity, array(0.5, 0.99, 0.999)) AS quantity_p50_p99_p999,
               SUM(CASE WHEN unit_price_ghs <= 0 THEN 1 ELSE 0 END) AS price_zero_or_negative,
               SUM(CASE WHEN discount_ghs < 0 THEN 1 ELSE 0 END) AS discount_negative,
               SUM(CASE WHEN discount_ghs > unit_price_ghs * quantity THEN 1 ELSE 0 END) AS discount_above_line_value,
               SUM(CASE WHEN discount_ghs = 0 THEN 1 ELSE 0 END) AS discount_zero,
               SUM(CASE WHEN discount_ghs > 0 AND promo_code IS NULL THEN 1 ELSE 0 END) AS discount_without_promo_code
        FROM orders_all""")
    show(spark, "Ten order lines with the largest quantity (for tracing)", """
        SELECT order_id, line_no, customer_id_text, product_id, quantity, unit_price_ghs, channel, order_ts, """ + SHORT_PATH + """ AS source_file
        FROM orders_all ORDER BY quantity DESC, order_id LIMIT 10""")
    show(spark, "Order unit price compared with the product list price", """
        SELECT o.layout, COUNT(*) AS row_count, SUM(CASE WHEN p.product_id IS NULL THEN 1 ELSE 0 END) AS no_matching_product,
               SUM(CASE WHEN o.unit_price_ghs = p.list_price_ghs THEN 1 ELSE 0 END) AS price_equals_list,
               percentile_approx(CAST(o.unit_price_ghs / p.list_price_ghs AS DOUBLE), array(0.01, 0.5, 0.99)) AS ratio_p01_p50_p99
        FROM orders_all o LEFT JOIN products p USING (product_id) GROUP BY o.layout ORDER BY o.layout""")
    show(spark, "Event price (as GHS) compared with the product list price", """
        SELECT e.layout, COUNT(*) AS row_count, SUM(CASE WHEN e.price_ghs_equivalent IS NULL THEN 1 ELSE 0 END) AS null_price,
               MIN(e.price_ghs_equivalent) AS min_price, MAX(e.price_ghs_equivalent) AS max_price,
               percentile_approx(e.price_ghs_equivalent / CAST(p.list_price_ghs AS DOUBLE), array(0.01, 0.5, 0.99)) AS ratio_p01_p50_p99
        FROM events_all e LEFT JOIN products p USING (product_id) GROUP BY e.layout ORDER BY e.layout""")
    show(spark, "Order lines: promo code present with zero discount, by promo code and channel", """
        SELECT promo_code, channel, COUNT(*) AS line_count,
               SUM(CASE WHEN discount_ghs = 0 THEN 1 ELSE 0 END) AS zero_discount_lines,
               SUM(CASE WHEN discount_ghs > 0 THEN 1 ELSE 0 END) AS positive_discount_lines
        FROM orders_all WHERE promo_code IS NOT NULL
        GROUP BY promo_code, channel HAVING SUM(CASE WHEN discount_ghs = 0 THEN 1 ELSE 0 END) > 0
        ORDER BY zero_discount_lines DESC""", max_rows=20)


def profile_relationships(spark):
    section("8. Relationships between sources")
    show(spark, "Product references that find no product", """
        SELECT 'events: product_id null' AS check_name, COUNT(*) AS row_count FROM events_all WHERE product_id IS NULL
        UNION ALL SELECT 'events: product_id not in products', COUNT(*) FROM events_all e LEFT ANTI JOIN products p ON e.product_id = p.product_id WHERE e.product_id IS NOT NULL
        UNION ALL SELECT 'orders: product_id not in products', COUNT(*) FROM orders_all o LEFT ANTI JOIN products p USING (product_id)
        UNION ALL SELECT 'promotions: hero_product_id not in products', COUNT(*) FROM promotions_raw r LEFT ANTI JOIN products p ON try_cast(r.hero_product_id AS INT) = p.product_id""")
    show(spark, "Events carrying an order_id: what are they, and do the orders exist?", """
        SELECT layout, event_type, COUNT(*) AS event_rows, COUNT(DISTINCT order_id) AS distinct_order_ids
        FROM events_all WHERE order_id IS NOT NULL GROUP BY layout, event_type ORDER BY layout, event_type""")
    show(spark, "Orders versus purchase events (events that carry an order_id)", """
        WITH event_orders AS (SELECT DISTINCT order_id FROM events_all WHERE order_id IS NOT NULL),
             line_orders AS (SELECT DISTINCT order_id FROM orders_all)
        SELECT (SELECT COUNT(*) FROM event_orders) AS orders_in_events,
               (SELECT COUNT(*) FROM line_orders) AS orders_in_order_lines,
               (SELECT COUNT(*) FROM event_orders e LEFT ANTI JOIN line_orders l USING (order_id)) AS in_events_not_in_orders,
               (SELECT COUNT(*) FROM line_orders l LEFT ANTI JOIN event_orders e USING (order_id)) AS in_orders_not_in_events""")
    show(spark, "Order timestamp minus first purchase-event timestamp, by channel and month (seconds)", """
        WITH purchase_time AS (SELECT order_id, MIN(event_ts) AS first_event_ts FROM events_all WHERE order_id IS NOT NULL GROUP BY order_id),
             order_time AS (SELECT order_id, MIN(channel) AS channel, MIN(order_ts) AS first_order_ts FROM orders_all GROUP BY order_id)
        SELECT o.channel, date_format(o.first_order_ts, 'yyyy-MM') AS order_month, COUNT(*) AS order_count,
               percentile_approx(unix_timestamp(o.first_order_ts) - unix_timestamp(p.first_event_ts), array(0.1, 0.5, 0.9)) AS seconds_p10_p50_p90
        FROM order_time o JOIN purchase_time p USING (order_id)
        GROUP BY 1, 2 ORDER BY 1, 2""", note="If order and event clocks agree, the percentiles stay near zero. A month where one channel moves away from zero deserves a closer look.", max_rows=80)


def profile_reference_files(spark):
    section("9. Promotion calendar and Finance corrections")
    show(spark, "Promotion calendar: every row, with parsed times", """
        SELECT promo_code, promo_name, category, hero_product_id, discount_pct, starts_at_local, ends_at_local,
               try_to_timestamp(starts_at_local, 'yyyy-MM-dd HH:mm') AS starts_parsed,
               try_to_timestamp(ends_at_local, 'yyyy-MM-dd HH:mm') AS ends_parsed,
               (unix_timestamp(try_to_timestamp(ends_at_local, 'yyyy-MM-dd HH:mm')) - unix_timestamp(try_to_timestamp(starts_at_local, 'yyyy-MM-dd HH:mm'))) / 3600 AS window_hours
        FROM promotions_raw ORDER BY starts_at_local""", max_rows=100)
    show(spark, "Promotion calendar checks", """
        SELECT COUNT(*) AS rows_in_calendar, COUNT(DISTINCT promo_code) AS distinct_codes,
               SUM(CASE WHEN try_to_timestamp(starts_at_local, 'yyyy-MM-dd HH:mm') IS NULL OR try_to_timestamp(ends_at_local, 'yyyy-MM-dd HH:mm') IS NULL THEN 1 ELSE 0 END) AS unparseable_times,
               SUM(CASE WHEN ends_at_local <= starts_at_local THEN 1 ELSE 0 END) AS end_not_after_start,
               (SELECT COUNT(*) FROM promotions_raw a JOIN promotions_raw b ON a.promo_code < b.promo_code
                WHERE a.starts_at_local < b.ends_at_local AND b.starts_at_local < a.ends_at_local) AS overlapping_window_pairs,
               (SELECT COUNT(*) FROM promotions_raw WHERE category <> 'ALL' AND category NOT IN (SELECT category FROM products)) AS category_not_in_products
        FROM promotions_raw""")
    show(spark, "Order promo codes that are not in the promotion calendar", """
        SELECT promo_code, COUNT(*) AS line_count FROM orders_all o
        LEFT ANTI JOIN promotions_raw r ON o.promo_code = r.promo_code
        WHERE o.promo_code IS NOT NULL GROUP BY promo_code ORDER BY line_count DESC""")
    show(spark, "Order lines per promo code against the calendar", """
        SELECT r.promo_code, r.category, r.starts_at_local, COUNT(o.order_id) AS order_lines_with_this_code
        FROM promotions_raw r LEFT JOIN orders_all o ON o.promo_code = r.promo_code
        GROUP BY r.promo_code, r.category, r.starts_at_local ORDER BY r.starts_at_local""", max_rows=100)
    show(spark, "Finance corrections: file summary", """
        SELECT COUNT(*) AS rows_in_file, COUNT(DISTINCT order_id, line_no) AS distinct_keys,
               SUM(CASE WHEN try_cast(correct_discount_ghs AS DECIMAL(12,2)) IS NULL THEN 1 ELSE 0 END) AS amount_not_a_number,
               SUM(CASE WHEN try_cast(line_no AS INT) IS NULL THEN 1 ELSE 0 END) AS line_no_not_a_number,
               COUNT(DISTINCT raised_on) AS distinct_raised_on, MIN(raised_on) AS first_raised_on, MAX(raised_on) AS last_raised_on
        FROM corrections_raw""")
    show(spark, "Finance corrections: reasons", """
        SELECT reason, COUNT(*) AS row_count, COUNT(DISTINCT order_id, line_no) AS distinct_keys
        FROM corrections_raw GROUP BY reason ORDER BY row_count DESC""")
    show(spark, "Finance corrections: how each correction row relates to the order lines", """
        SELECT matching_order_lines, COUNT(*) AS correction_rows FROM (
            SELECT c.order_id, c.line_no, COUNT(o.order_id) AS matching_order_lines
            FROM corrections_raw c LEFT JOIN orders_all o
                 ON o.order_id = c.order_id AND o.line_no = try_cast(c.line_no AS INT)
            GROUP BY c.order_id, c.line_no, c.correct_discount_ghs, c.reason)
        GROUP BY matching_order_lines ORDER BY matching_order_lines""")
    show(spark, "Finance corrections: rows repeated in the file, and rows with no order line", """
        SELECT c.order_id, c.line_no, c.correct_discount_ghs, c.reason,
               COUNT(*) OVER (PARTITION BY c.order_id, c.line_no) AS times_in_file,
               (SELECT COUNT(*) FROM orders_all o WHERE o.order_id = c.order_id AND o.line_no = try_cast(c.line_no AS INT)) AS matching_order_lines
        FROM corrections_raw c
        WHERE (SELECT COUNT(*) FROM orders_all o WHERE o.order_id = c.order_id AND o.line_no = try_cast(c.line_no AS INT)) = 0
           OR (SELECT COUNT(*) FROM corrections_raw d WHERE d.order_id = c.order_id AND d.line_no = c.line_no) > 1
        ORDER BY c.order_id, c.line_no""")
    show(spark, "Finance corrections: recorded discount against corrected discount for matching lines", """
        SELECT o.channel, o.promo_code, COUNT(*) AS matched_lines, SUM(o.discount_ghs) AS recorded_discount_total,
               SUM(try_cast(c.correct_discount_ghs AS DECIMAL(12,2))) AS corrected_discount_total
        FROM (SELECT DISTINCT order_id, line_no, correct_discount_ghs FROM corrections_raw) c
        JOIN (SELECT DISTINCT order_id, line_no, channel, promo_code, discount_ghs FROM orders_all) o
          ON o.order_id = c.order_id AND o.line_no = try_cast(c.line_no AS INT)
        GROUP BY o.channel, o.promo_code ORDER BY matched_lines DESC""")


def profile_concentration(spark):
    section("10. Concentration (uneven work and uneven demand)")
    show(spark, "Share of all events held by the ten busiest products", """
        WITH per_product AS (SELECT product_id, COUNT(*) AS event_rows FROM events_all GROUP BY product_id),
             ranked AS (SELECT product_id, event_rows, ROW_NUMBER() OVER (ORDER BY event_rows DESC) AS busiest_rank FROM per_product)
        SELECT busiest_rank, product_id, event_rows,
               ROUND(100.0 * event_rows / (SELECT SUM(event_rows) FROM per_product), 3) AS percent_of_all_events
        FROM ranked WHERE busiest_rank <= 10 ORDER BY busiest_rank""")
    show(spark, "Share of all order lines held by the ten biggest customers", """
        WITH per_customer AS (SELECT customer_id_text, COUNT(*) AS line_count, SUM(quantity) AS units FROM orders_all GROUP BY customer_id_text),
             ranked AS (SELECT *, ROW_NUMBER() OVER (ORDER BY units DESC) AS biggest_rank FROM per_customer)
        SELECT biggest_rank, customer_id_text, line_count, units,
               ROUND(100.0 * units / (SELECT SUM(units) FROM per_customer), 3) AS percent_of_all_units
        FROM ranked WHERE biggest_rank <= 10 ORDER BY biggest_rank""")
    show(spark, "Events per day: quietest and busiest days", """
        SELECT MIN(events_that_day) AS quietest_day, percentile_approx(events_that_day, 0.5) AS median_day, MAX(events_that_day) AS busiest_day,
               COUNT(*) AS days_with_events FROM (SELECT CAST(event_ts AS DATE) AS day, COUNT(*) AS events_that_day FROM events_all GROUP BY 1)""")


SECTIONS = [profile_inventory, profile_missing_values, profile_categories, profile_duplicates,
            profile_identifiers, profile_timestamps, profile_values, profile_relationships,
            profile_reference_files, profile_concentration]


# -------------------------------------------------------------------- main
def run_profile(data_folder, log_folder=None, spark_master=None, only_sections=None):
    if not Path(data_folder).is_dir():
        sys.exit(f"Data folder not found: {data_folder}")
    sections_to_run = SECTIONS
    if only_sections:
        known_names = {section_function.__name__: section_function for section_function in SECTIONS}
        unknown_names = [name for name in only_sections if name not in known_names]
        if unknown_names:
            sys.exit(f"Unknown section(s) {unknown_names}. Choose from {list(known_names)}")
        sections_to_run = [known_names[name] for name in only_sections]
    with run_log("profile_source_data", log_folder=log_folder, data_folder=data_folder,
                 sections=[section_function.__name__ for section_function in sections_to_run]) as logger:
        spark = build_spark_session("01_profile_source_data", master=spark_master)
        print("# Source profile\n")
        print(f"- Run ID: `{logger.run_id}`")
        print(f"- Data folder: `{data_folder}`")
        print(f"- Spark version: {spark.version}")
        print(f"- Session time zone: {spark.conf.get('spark.sql.session.timeZone')}")
        register_source_views(spark, data_folder, logger)
        for profile_section in sections_to_run:
            section_started = time.time()
            profile_section(spark)
            logger.info(f"SECTION {profile_section.__name__} seconds={time.time() - section_started:.1f}")
        spark.stop()


def main():
    data_folder = sys.argv[1].rstrip("/") if len(sys.argv) > 1 else str(DATA_DIR)
    run_profile(data_folder, only_sections=sys.argv[2:])


if __name__ == "__main__":
    main()
