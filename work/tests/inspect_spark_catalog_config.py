
#!/usr/bin/env python3
"""Inspect the effective Spark and Iceberg catalog configuration."""

import logging
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession


WORK_DIR = Path(__file__).resolve().parents[1]
LOG_DIR = WORK_DIR / "tests" / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

LOG_FILE = LOG_DIR / "spark_catalog_config.log"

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

    try:
        logger.info("Starting Spark catalog configuration inspection.")
        logger.info("SPARK_HOME: %s", os.getenv("SPARK_HOME"))
        logger.info("SPARK_CONF_DIR: %s", os.getenv("SPARK_CONF_DIR"))

        for path in [
            "/usr/local/spark/conf/spark-defaults.conf",
            "/usr/local/spark-4.1.2-bin-hadoop3/conf/spark-defaults.conf",
        ]:
            logger.info(
                "Configuration file %s exists: %s",
                path,
                Path(path).exists(),
            )

        spark = (
            SparkSession.builder
            .appName("spark-catalog-config-inspection")
            .getOrCreate()
        )

        logger.info("Spark version: %s", spark.version)

        for key in [
            "spark.sql.catalog.lake",
            "spark.sql.catalog.lake.type",
            "spark.sql.catalog.lake.warehouse",
            "spark.jars",
            "spark.sql.extensions",
        ]:
            value = spark.conf.get(key, "<NOT SET>")
            logger.info("%s = %s", key, value)

        logger.info("Catalogs reported by Spark:")
        spark.sql("SHOW CATALOGS").show(truncate=False)

        logger.info("Relevant SparkContext configuration:")
        for key, value in sorted(spark.sparkContext.getConf().getAll()):
            if "catalog" in key.lower() or "iceberg" in key.lower():
                logger.info("%s = %s", key, value)

    except Exception:
        logger.exception("Configuration inspection failed.")
        return 1

    finally:
        if spark is not None:
            spark.stop()

        logger.info("Evidence log: %s", LOG_FILE)

    return 0


if __name__ == "__main__":
    sys.exit(main())
