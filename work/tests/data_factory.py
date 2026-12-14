"""Helpers for creating miniature source datasets for tests."""

import datetime
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from common.schemas import SOURCE_CONTRACTS


# PyArrow types used by the source contracts.
ARROW_TYPES = {
    "string": pa.string(),
    "int32": pa.int32(),
    "int64": pa.int64(),
    "double": pa.float64(),
    "decimal128(12, 2)": pa.decimal128(12, 2),
    "timestamp[us]": pa.timestamp("us"),
    "date32[day]": pa.date32(),
    "timestamp[us, tz=UTC]": pa.timestamp("us", tz="UTC"),
}


# Small representative values for each supported type.
SAMPLE_VALUES = {
    "string": "x",
    "int32": 1,
    "int64": 2,
    "double": 1.5,
    "decimal128(12, 2)": Decimal("9.99"),
    "timestamp[us]": datetime.datetime(2025, 1, 1, 12, 0, 0),
    "date32[day]": datetime.date(2025, 1, 1),
    "timestamp[us, tz=UTC]": datetime.datetime(
        2025, 1, 1, 12, 0, 0,
        tzinfo=datetime.timezone.utc,
    ),
}


# Expected values after Spark casts each column to string.
EXPECTED_TEXT = {
    "string": "x",
    "int32": "1",
    "int64": "2",
    "double": "1.5",
    "decimal128(12, 2)": "9.99",
    "timestamp[us]": "2025-01-01 12:00:00",
    "date32[day]": "2025-01-01",
    "timestamp[us, tz=UTC]": "2025-01-01 12:00:00",
}


def write_tiny_file(file_path, contract_name, row_count=3, changes=None):
    """Write a small Parquet file for one source contract."""

    if contract_name not in SOURCE_CONTRACTS:
        raise ValueError(f"Unknown source contract: {contract_name}")

    if row_count < 0:
        raise ValueError("row_count cannot be negative.")

    file_path = Path(file_path)
    changes = changes or {}
    columns = {}

    for name, footer_type, _spark_type in SOURCE_CONTRACTS[contract_name]:
        if name in changes.get("drop", []):
            continue

        output_type = changes.get("retype", {}).get(name, footer_type)
        output_name = changes.get("rename", {}).get(name, name)

        if output_type not in ARROW_TYPES:
            raise ValueError(f"Unsupported test data type: {output_type}")

        columns[output_name] = pa.array(
            [SAMPLE_VALUES[output_type]] * row_count,
            type=ARROW_TYPES[output_type],
        )

    for extra_name in changes.get("add", []):
        columns[extra_name] = pa.array(
            ["x"] * row_count,
            type=pa.string(),
        )

    file_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table(columns), file_path)


def write_tiny_dataset(data_folder):
    """Create a miniature dataset using the lab's source directory layout."""

    data_folder = Path(data_folder)

    tiny_files = {
        "clickstream/year=2025/month=01/part-00000.parquet":
            "clickstream_legacy",
        "clickstream/ingest_date=2025-08-01/part-00000.parquet":
            "clickstream_platform",
        "orders/export_date=2025-02-02/part-00000.parquet":
            "orders_legacy",
        "orders/export_date=2025-09-02/part-00000.parquet":
            "orders_platform",
        "reference/products.parquet": "products",
    }

    for relative_path, contract_name in tiny_files.items():
        write_tiny_file(
            data_folder / relative_path,
            contract_name,
        )

    reference_folder = data_folder / "reference"
    reference_folder.mkdir(parents=True, exist_ok=True)

    (reference_folder / "promotions.csv").write_text(
        "promo_code,promo_name,category,hero_product_id,"
        "discount_pct,starts_at_local,ends_at_local\n"
        "FS2501A,Flash sale: Test,Groceries,1,20,"
        "2025-01-05 20:00,2025-01-05 22:00\n",
        encoding="utf-8",
    )

    corrections_folder = data_folder / "corrections"
    corrections_folder.mkdir(parents=True, exist_ok=True)

    (corrections_folder / "finance_corrections.csv").write_text(
        "order_id,line_no,correct_discount_ghs,reason,raised_on\n"
        "x,1,3.75,test reason,2026-09-18\n"
        "KK-0,1,5.00,test reason,2026-09-18\n",
        encoding="utf-8",
    )
