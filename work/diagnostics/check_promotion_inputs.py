#!/usr/bin/env python3

import sys
from pathlib import Path

WORK_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORK_ROOT))

from common.spark_session import build_spark_session

spark = build_spark_session("CheckPromotionInputs")

tables = [
    "lake.curated.dim_promotion",
    "lake.curated.fact_clickstream_event",
    "lake.curated.fact_order_line_corrected",
]

try:
    for table in tables:
        print(f"{table}: {spark.catalog.tableExists(table)}")
finally:
    spark.stop()