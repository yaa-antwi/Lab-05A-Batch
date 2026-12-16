
#!/usr/bin/env python3
"""Verify that monthly development can use an isolated Iceberg catalog."""

import logging
import sys
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession


WORK_DIR = Path(__file__).resolve().parents[1]
LOG_DIR = WORK_DIR / "tests" / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

RUN_ID = datetime.now().strftime("%Y%m%d_%H%M%S")
LOG_FILE = LOG_DIR / f"monthly_catalog_isolation_{RUN_ID}.log"

WAREHOUSE = "/home/jovyan/lake/monthly_test/warehouse"
NAMESPACE = "monthly_test.smoke"
TABLE = f"{NAMESPACE}.probe"


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)

logger = logging.getLogger(__name__)


def main():
    spark = None
    test_passed = False

    logger.info("Starting isolated Iceberg catalog test.")
    logger.info("Run ID: %s", RUN_ID)
    logger.info("Test warehouse: %s", WAREHOUSE)
    logger.info("Test table: %s", TABLE)

    # Refuse to reuse an existing test warehouse.
    if Path(WAREHOUSE).exists():
        logger.error(
            "STOP: test warehouse already exists. "
            "Inspect it before deciding whether it can be reused."
        )
        return 1

    try:
        # Register a second catalog before creating the Spark session.
        spark = (
            SparkSession.builder
            .appName("monthly-catalog-isolation-test")
            .config(
                "spark.sql.catalog.monthly_test",
                "org.apache.iceberg.spark.SparkCatalog",
            )
            .config("spark.sql.catalog.monthly_test.type", "hadoop")
            .config(
                "spark.sql.catalog.monthly_test.warehouse",
                WAREHOUSE,
            )
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )

        spark.sparkContext.setLogLevel("ERROR")

        logger.info("Spark version: %s", spark.version)

        # Confirm both catalogs are visible.
        catalogs = [
            row["catalog"]
            for row in spark.sql("SHOW CATALOGS").collect()
        ]
        logger.info("Registered catalogs: %s", catalogs)

        if "lake" not in catalogs:
            raise RuntimeError("Existing lake catalog is not visible.")

        if "monthly_test" not in catalogs:
            raise RuntimeError("Monthly test catalog was not registered.")

        # Check that the existing production namespace is visible.
        production_namespaces = [
            row["namespace"]
            for row in spark.sql("SHOW NAMESPACES IN lake").collect()
        ]
        logger.info(
            "Namespaces visible in lake: %s",
            production_namespaces,
        )

        # Never overwrite an existing smoke-test namespace.
        existing_namespaces = [
            row["namespace"]
            for row in spark.sql(
                "SHOW NAMESPACES IN monthly_test"
            ).collect()
        ]

        if "smoke" in existing_namespaces:
            raise RuntimeError(
                "Smoke-test namespace already exists. "
                "Refusing to overwrite it."
            )

        # Create a disposable table in the isolated catalog.
        spark.sql(f"CREATE NAMESPACE {NAMESPACE}")

        spark.sql(f"""
            CREATE TABLE {TABLE} (
                id BIGINT,
                description STRING
            )
            USING iceberg
        """)

        logger.info("Created isolated Iceberg table.")

        spark.sql(f"""
            INSERT INTO {TABLE}
            VALUES (1, 'isolated catalog test')
        """)

        logger.info("Inserted one test row.")

        # Record the actual Iceberg table location.
        description = spark.sql(
            f"DESCRIBE TABLE EXTENDED {TABLE}"
        ).collect()

        table_location = None

        for row in description:
            if row["col_name"].strip() == "Location":
                table_location = row["data_type"]
                break

        logger.info("Actual table location: %s", table_location)

        if not table_location:
            raise RuntimeError("Could not determine table location.")

        if "/monthly_test/warehouse/" not in table_location:
            raise RuntimeError(
                "Table location is outside the isolated test warehouse."
            )

        # Read the row back and verify its contents.
        rows = spark.table(TABLE).collect()

        logger.info("Read-back rows: %s", rows)

        if len(rows) != 1:
            raise AssertionError(
                f"Expected one row, received {len(rows)}."
            )

        if rows[0]["id"] != 1:
            raise AssertionError("Read-back ID did not match.")

        if rows[0]["description"] != "isolated catalog test":
            raise AssertionError("Read-back description did not match.")

        logger.info("Insert and read-back validation passed.")

        # Remove only the temporary objects created by this test.
        spark.sql(f"DROP TABLE {TABLE}")
        spark.sql(f"DROP NAMESPACE {NAMESPACE}")

        logger.info("Temporary test table and namespace removed.")

        test_passed = True
        logger.info("RESULT: PASS")

    except Exception:
        logger.exception("RESULT: FAIL")
        return 1

    finally:
        if spark is not None:
            spark.stop()
            logger.info("Spark session stopped.")

        logger.info("Evidence log: %s", LOG_FILE)

    return 0 if test_passed else 1


if __name__ == "__main__":
    sys.exit(main())
