"""Shared readers for the Kloud Kart source exports."""

from pathlib import Path

from pyspark.sql import functions as F

from common import config
from common.config import DATA_DIR
from common.export_contract import (
    check_csv_header,
    group_files_by_contract,
    require_some_files,
)
from common.schemas import (
    LEGACY_CLICKSTREAM_SCHEMA,
    PLATFORM_CLICKSTREAM_SCHEMA,
    LEGACY_ORDERS_SCHEMA,
    PLATFORM_ORDERS_SCHEMA,
    PRODUCTS_SCHEMA,
    PROMOTIONS_SCHEMA,
    FINANCE_CORRECTIONS_SCHEMA,
)


def find_parquet_files(folder, pattern):
    """Find Parquet files matching a source partition pattern."""
    files = sorted(
        path
        for path in Path(folder).glob(pattern)
        if path.is_file()
    )

    require_some_files(files, f"{folder}/{pattern}")

    return files


def add_source_file(dataframe):
    """Add the original file path to each source record."""
    return dataframe.withColumn(
        "source_file",
        F.input_file_name(),
    )


def read_clickstream(spark, source_type, data_root=DATA_DIR, *, files=None):
    """Validate and read one clickstream format with its explicit schema."""
    source_root = Path(data_root) / "clickstream"

    contracts = {
        "legacy": (
            config.CLICKSTREAM_LEGACY_FILES,
            "clickstream_legacy",
            LEGACY_CLICKSTREAM_SCHEMA,
        ),
        "platform": (
            config.CLICKSTREAM_PLATFORM_FILES,
            "clickstream_platform",
            PLATFORM_CLICKSTREAM_SCHEMA,
        ),
    }

    if source_type not in contracts:
        raise ValueError(
            f"Unknown clickstream source type: {source_type}"
        )

    pattern, contract_name, schema = contracts[source_type]
    if files is None:
        files = find_parquet_files(Path(data_root), pattern)

    grouped_files = group_files_by_contract(
        files,
        [contract_name],
    )

    file_paths = [
        str(path)
        for path in grouped_files[contract_name]
    ]

    dataframe = (
        spark.read
        .schema(schema)
        .option("basePath", str(source_root))
        .parquet(*file_paths)
    )

    return add_source_file(dataframe)


def read_orders(spark, data_root=DATA_DIR, *, files=None):
    """Classify, validate and read legacy and platform order exports."""
    orders_root = Path(data_root) / "orders"

    if files is None:
        files = find_parquet_files(Path(data_root), config.ORDER_FILES)

    grouped_files = group_files_by_contract(
        files,
        ["orders_legacy", "orders_platform"],
    )

    schemas = {
        "orders_legacy": LEGACY_ORDERS_SCHEMA,
        "orders_platform": PLATFORM_ORDERS_SCHEMA,
    }

    datasets = {}

    for contract_name, schema in schemas.items():
        file_paths = [
            str(path)
            for path in grouped_files[contract_name]
        ]

        if not file_paths:
            continue

        dataframe = (
            spark.read
            .schema(schema)
            .option("basePath", str(orders_root))
            .parquet(*file_paths)
        )

        dataset_name = contract_name.replace(
            "orders_", ""
        ) + "_orders"

        datasets[dataset_name] = add_source_file(dataframe)

    return datasets


def read_reference_data(spark, data_root=DATA_DIR):
    """Validate and read products, promotions and Finance corrections."""
    data_root = Path(data_root)

    products_path = data_root / config.PRODUCTS_FILE
    promotions_path = data_root / config.PROMOTIONS_FILE
    corrections_path = data_root / config.CORRECTIONS_FILE

    for file_path in (
        products_path,
        promotions_path,
        corrections_path,
    ):
        if not file_path.is_file():
            raise FileNotFoundError(
                f"Required source file not found: {file_path}"
            )

    # Validate the products Parquet footer against its exact contract.
    grouped_products = group_files_by_contract(
        [str(products_path)],
        ["products"],
    )

    products = (
        spark.read
        .schema(PRODUCTS_SCHEMA)
        .parquet(*grouped_products["products"])
    )

    # Validate CSV headers before Spark reads the files.
    check_csv_header(
        promotions_path,
        PROMOTIONS_SCHEMA.fieldNames(),
    )

    check_csv_header(
        corrections_path,
        FINANCE_CORRECTIONS_SCHEMA.fieldNames(),
    )

    promotions = (
        spark.read
        .schema(PROMOTIONS_SCHEMA)
        .option("header", True)
        .option("mode", "FAILFAST")
        .csv(str(promotions_path))
    )

    corrections = (
        spark.read
        .schema(FINANCE_CORRECTIONS_SCHEMA)
        .option("header", True)
        .option("mode", "FAILFAST")
        .csv(str(corrections_path))
    )

    return {
        "products": add_source_file(products),
        "promotions": add_source_file(promotions),
        "finance_corrections": add_source_file(corrections),
    }


def read_all_sources(spark, data_root=DATA_DIR):
    """Read all source datasets and return them by dataset name."""
    datasets = {
        "legacy_clickstream": read_clickstream(
            spark,
            "legacy",
            data_root,
        ),
        "platform_clickstream": read_clickstream(
            spark,
            "platform",
            data_root,
        ),
    }

    datasets.update(read_orders(spark, data_root))
    datasets.update(read_reference_data(spark, data_root))

    return datasets
