"""Shared settings for the Kloud Kart 05A pipeline. No secrets live here."""

import os
from pathlib import Path

# Project and infrastructure paths
WORK_DIR = Path(__file__).resolve().parents[1]
LOG_DIR = WORK_DIR / "logs"

# The data folder can be changed per run: DATASET_DIR=/home/jovyan/data/dev
DATA_DIR = Path(os.getenv("DATASET_DIR", "/home/jovyan/data/history"))

# Where each raw source sits, relative to the data folder.
CLICKSTREAM_LEGACY_FILES = "clickstream/year=*/month=*/*.parquet"
CLICKSTREAM_PLATFORM_FILES = "clickstream/ingest_date=*/*.parquet"
ORDER_FILES = "orders/export_date=*/*.parquet"
PRODUCTS_FILE = "reference/products.parquet"
PROMOTIONS_FILE = "reference/promotions.csv"
CORRECTIONS_FILE = "corrections/finance_corrections.csv"
