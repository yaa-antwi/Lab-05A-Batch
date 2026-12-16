
#!/usr/bin/env python3
"""Read-only inspection of existing curated Iceberg table schemas."""

import sys
from pathlib import Path

WORK_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORK_ROOT))

from common.config import DATA_DIR
from common.spark_session import build_spark_session, stop_spark_session

CATALOG = "lake"
NAMESPACE = "curated"

TABLE_NAMES = [
    "fact_clickstream_event",
    "fact_order_line_original",
    "fact_order_line_corrected",
    "finance_correction_audit",
    "dim_product",
    "dim_promotion",
    "source_reconciliation",
    "source_exceptions",
    "fact_promotion_performance",
]


def main():
    spark = build_spark_session(
        "KloudKart-05A-InspectCuratedSchemas"
    )

    try:
        print(f"DATASET_DIR={DATA_DIR}")

        for name in TABLE_NAMES:
            table = f"{CATALOG}.{NAMESPACE}.{name}"

            print("\n" + "=" * 70)
            print(f"TABLE: {table}")

            if not spark.catalog.tableExists(table):
                print("STATUS: TABLE DOES NOT EXIST")
                continue

            print("STATUS: EXISTS")
            spark.table(table).printSchema()

            print("TABLE DETAILS:")
            spark.sql(
                f"DESCRIBE TABLE EXTENDED {table}"
            ).show(100, truncate=False)

    finally:
        stop_spark_session(spark)


if __name__ == "__main__":
    main()
