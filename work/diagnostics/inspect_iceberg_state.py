
#!/usr/bin/env python3
"""Read-only inspection of the current curated Iceberg tables."""

import logging
import sys
from datetime import datetime
from pathlib import Path

WORK_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORK_ROOT))

from common.spark_results import bounded_rows

from common.spark_session import (
    build_spark_session,
    stop_spark_session,
)


TABLES = [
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

CATALOG = "lake"
NAMESPACE = "curated"

LOG_DIR = WORK_ROOT / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

RUN_TIMESTAMP = datetime.now().strftime("%Y%m%d_%H%M%S")
LOG_FILE = LOG_DIR / f"stage2_iceberg_inspection_{RUN_TIMESTAMP}.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)

logger = logging.getLogger(__name__)


def inspect_metadata_table(spark, table, metadata_name, order_column=None):
    """Inspect an Iceberg metadata table without changing it."""

    metadata_table = f"{table}.{metadata_name}"

    logger.info("METADATA_TABLE=%s", metadata_table)

    try:
        query = f"SELECT * FROM {metadata_table}"

        if order_column:
            query += f" ORDER BY {order_column} DESC"

        query += " LIMIT 10"

        rows = spark.sql(query).take(10)

        if not rows:
            logger.info("No rows returned.")

        for row in rows:
            logger.info("%s", row.asDict(recursive=True))

    except Exception as error:
        logger.warning(
            "Could not inspect %s: %s",
            metadata_table,
            str(error).splitlines()[0],
        )


def inspect_table(spark, table_name):
    table = f"{CATALOG}.{NAMESPACE}.{table_name}"

    logger.info("")
    logger.info("=" * 70)
    logger.info("TABLE=%s", table)
    logger.info("=" * 70)

    if not spark.catalog.tableExists(table):
        logger.error("TABLE_NOT_FOUND=%s", table)
        return

    dataframe = spark.table(table)

    logger.info("TABLE_EXISTS=True")
    logger.info("COLUMNS=%s", dataframe.columns)
    logger.info("SCHEMA=%s", dataframe.schema.simpleString())

    logger.info("TABLE_DEFINITION_AND_PARTITIONING")

    description = spark.sql(
        f"DESCRIBE TABLE EXTENDED {table}"
    )

    for row in bounded_rows(description, 256):
        logger.info("%s", row.asDict(recursive=True))

    inspect_metadata_table(
        spark,
        table,
        "history",
        "made_current_at",
    )

    inspect_metadata_table(
        spark,
        table,
        "snapshots",
        "committed_at",
    )

    inspect_metadata_table(
        spark,
        table,
        "metadata_log_entries",
        "timestamp",
    )

    inspect_metadata_table(
        spark,
        table,
        "partitions",
    )


def main():
    spark = None

    try:
        logger.info("Starting read-only Iceberg inspection.")

        spark = build_spark_session(
            "DE05 Stage 2 Iceberg Inspection"
        )

        logger.info("SPARK_VERSION=%s", spark.version)
        logger.info(
            "WAREHOUSE=%s",
            spark.conf.get(
                "spark.sql.catalog.lake.warehouse",
                "not reported",
            ),
        )

        spark.sql(
            f"SHOW NAMESPACES IN {CATALOG}"
        ).show(truncate=False)

        for table_name in TABLES:
            inspect_table(spark, table_name)

        logger.info("")
        logger.info("INSPECTION_COMPLETE=True")
        logger.info("NO_TABLES_WERE_MODIFIED=True")

    except Exception:
        logger.exception("ICEBERG_INSPECTION_FAILED")
        return 1

    finally:
        stop_spark_session(spark)
        logger.info("INSPECTION_LOG=%s", LOG_FILE)

    return 0


if __name__ == "__main__":
    sys.exit(main())
