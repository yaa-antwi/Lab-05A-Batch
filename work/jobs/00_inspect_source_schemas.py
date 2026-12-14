
"""Inspect distinct Parquet schemas without reading or changing raw records."""

import glob
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pyarrow.parquet as pq

from common import config


SOURCE_GROUPS = {
    "clickstream, legacy": config.CLICKSTREAM_LEGACY_FILES,
    "clickstream, platform": config.CLICKSTREAM_PLATFORM_FILES,
    "orders": config.ORDER_FILES,
    "products": config.PRODUCTS_FILE,
}


def main():
    if len(sys.argv) > 2:
        sys.exit("Usage: 00_inspect_source_schemas.py [data folder]")

    data_root = Path(
        sys.argv[1] if len(sys.argv) == 2 else config.DATA_DIR
    ).resolve()

    if not data_root.is_dir():
        sys.exit(f"Data folder not found: {data_root}")

    failed = False
    print(f"Data folder: {data_root}")

    for name, pattern in SOURCE_GROUPS.items():
        files = sorted(glob.glob(str(data_root / pattern), recursive=True))
        schemas = {}

        print(f"\n## {name}")

        if not files:
            print(f"ERROR: no files found for {pattern}")
            failed = True
            continue

        for file_path in files:
            try:
                schema = pq.read_schema(file_path)
                schemas.setdefault(str(schema), (schema, []))[1].append(file_path)
            except Exception as error:
                print(f"ERROR: {file_path}: {error}")
                failed = True

        print(f"Files found: {len(files):,}")
        print(f"Distinct schemas: {len(schemas)}")

        for number, (schema, schema_files) in enumerate(
            (schemas[key] for key in sorted(schemas)), start=1
        ):
            first_file = Path(schema_files[0]).relative_to(data_root)
            print(f"\nSchema {number}: {len(schema_files):,} files")
            print(f"Example: {first_file}")
            print("| column | type |")
            print("|---|---|")

            for field in schema:
                print(f"| {field.name} | {field.type} |")

    if failed:
        print("\nFAILED: one or more source files could not be inspected.")
        return 1

    print("\nSUCCESS: all source groups were inspected.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
