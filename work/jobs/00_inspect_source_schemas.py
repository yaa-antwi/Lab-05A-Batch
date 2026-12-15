
"""Inspect source Parquet schemas against the shared source contracts."""

import argparse
import sys
from pathlib import Path

WORK_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORK_DIR))

import pyarrow.parquet as pq

from common import config, schemas
from common.run_logging import run_log


SOURCE_GROUPS = {
    "clickstream, legacy": {
        "pattern": config.CLICKSTREAM_LEGACY_FILES,
        "contracts": ["clickstream_legacy"],
    },
    "clickstream, platform": {
        "pattern": config.CLICKSTREAM_PLATFORM_FILES,
        "contracts": ["clickstream_platform"],
    },
    "orders": {
        "pattern": config.ORDER_FILES,
        "contracts": ["orders_legacy", "orders_platform"],
    },
    "products": {
        "pattern": config.PRODUCTS_FILE,
        "contracts": ["products"],
    },
}


def parse_args():
    """Parse the optional source data folder."""
    parser = argparse.ArgumentParser(
        description="Inspect Kloud Kart source Parquet schemas."
    )
    parser.add_argument(
        "data_folder",
        nargs="?",
        type=Path,
        default=config.DATA_DIR,
        help="Source data folder. Defaults to DATA_DIR in common.config.",
    )
    return parser.parse_args()


def get_schema_signature(schema):
    """Return ordered field names, types and nullability."""
    return tuple(
        (field.name, str(field.type), field.nullable)
        for field in schema
    )


def get_contract_signatures(contract_names):
    """Build expected field signatures from the shared contracts."""
    signatures = {}

    for contract_name in contract_names:
        columns = schemas.SOURCE_CONTRACTS[contract_name]

        signatures[contract_name] = tuple(
            (name, footer_type)
            for name, footer_type, _ in columns
        )

    return signatures


def identify_contract(schema, contract_signatures):
    """Identify the expected contract matching a Parquet schema."""
    actual_signature = tuple(
        (field.name, str(field.type))
        for field in schema
    )

    for contract_name, expected_signature in contract_signatures.items():
        if actual_signature == expected_signature:
            return contract_name

    return "UNRECOGNISED"


def inspect_source_group(name, settings, data_root, logger):
    """Inspect and classify the Parquet files in one source group."""
    pattern = settings["pattern"]
    contract_signatures = get_contract_signatures(
        settings["contracts"]
    )

    logger.info("SOURCE=%s PATTERN=%s", name, pattern)

    files = sorted(
        path
        for path in data_root.glob(pattern)
        if path.is_file()
    )

    logger.info("FILES_FOUND=%s COUNT=%s", name, len(files))

    if not files:
        logger.error("NO_FILES_FOUND SOURCE=%s", name)
        return False

    schema_groups = {}
    failures = []

    for file_path in files:
        try:
            schema = pq.read_schema(file_path)
            signature = get_schema_signature(schema)

            if signature not in schema_groups:
                schema_groups[signature] = {
                    "schema": schema,
                    "files": [],
                }

            schema_groups[signature]["files"].append(file_path)

        except Exception as error:
            failures.append((file_path, error))

    inspected_count = sum(
        len(group["files"])
        for group in schema_groups.values()
    )

    contract_counts = {
        contract_name: 0
        for contract_name in settings["contracts"]
    }
    contract_counts["UNRECOGNISED"] = 0

    logger.info(
        "SOURCE_SUMMARY=%s FOUND=%s INSPECTED=%s FAILED=%s "
        "DISTINCT_SCHEMAS=%s",
        name,
        len(files),
        inspected_count,
        len(failures),
        len(schema_groups),
    )

    for number, signature in enumerate(sorted(schema_groups), start=1):
        group = schema_groups[signature]
        schema = group["schema"]
        schema_files = group["files"]

        contract_name = identify_contract(
            schema,
            contract_signatures,
        )
        contract_counts[contract_name] += len(schema_files)

        example_file = schema_files[0].relative_to(data_root)

        logger.info(
            "SCHEMA=%s NUMBER=%s FILES=%s CONTRACT=%s EXAMPLE=%s",
            name,
            number,
            len(schema_files),
            contract_name,
            example_file,
        )

        logger.info("SCHEMA_COLUMNS=%s NUMBER=%s", name, number)
        logger.info("| column | type | nullable |")

        for field in schema:
            logger.info(
                "| %s | %s | %s |",
                field.name,
                field.type,
                field.nullable,
            )

    for contract_name, count in contract_counts.items():
        logger.info(
            "CONTRACT_MATCHES=%s CONTRACT=%s FILES=%s",
            name,
            contract_name,
            count,
        )

    for file_path, error in failures:
        logger.error(
            "SCHEMA_INSPECTION_FAILED FILE=%s ERROR=%s: %s",
            file_path.relative_to(data_root),
            type(error).__name__,
            error,
        )

    has_unrecognised = contract_counts["UNRECOGNISED"] > 0

    if has_unrecognised:
        logger.error(
            "UNRECOGNISED_SCHEMAS SOURCE=%s COUNT=%s",
            name,
            contract_counts["UNRECOGNISED"],
        )

    return not failures and not has_unrecognised


def main():
    """Inspect every configured Parquet source group."""
    args = parse_args()
    data_root = args.data_folder.resolve()

    with run_log(
        "00_inspect_source_schemas",
        data_folder=str(data_root),
    ) as logger:

        if not data_root.is_dir():
            raise FileNotFoundError(
                f"Source data folder not found: {data_root}"
            )

        logger.info("DATA_FOLDER=%s", data_root)

        all_successful = True

        for name, settings in SOURCE_GROUPS.items():
            successful = inspect_source_group(
                name=name,
                settings=settings,
                data_root=data_root,
                logger=logger,
            )

            if not successful:
                all_successful = False

        if not all_successful:
            raise RuntimeError(
                "One or more source groups failed schema inspection "
                "or did not match an expected source contract."
            )

        logger.info("ALL_SOURCE_GROUPS_INSPECTED_SUCCESSFULLY")


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(
            f"JOB FAILED: {type(error).__name__}: {error}",
            file=sys.stderr,
        )
        sys.exit(1)
