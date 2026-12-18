"""Local file inventory used to reject stale monthly source selections."""
from pathlib import Path

from common import config


def inventory(root):
    root = Path(root)
    allowed = set()
    for pattern in (config.CLICKSTREAM_LEGACY_FILES, config.CLICKSTREAM_PLATFORM_FILES,
                    config.ORDER_FILES):
        matches = {p for p in root.glob(pattern) if p.is_file()}
        if not matches:
            raise ValueError(f"No files match {pattern}")
        allowed.update(matches)
    allowed.update(root / name for name in (
        config.PRODUCTS_FILE, config.PROMOTIONS_FILE, config.CORRECTIONS_FILE
    ))
    extra = {p for p in root.rglob("*") if p.suffix.lower() in (".csv", ".parquet")
             and p.is_file()} - allowed
    if extra:
        raise ValueError(f"Unrecognised export path: {min(extra)}")
    result = {}
    for path in allowed:
        stat = path.stat()
        result[str(path)] = [stat.st_size, stat.st_mtime_ns]
    return result


def check_inventory(expected, actual):
    if not expected:
        raise ValueError("Old manifest. Prepare a new manifest before monthly processing.")
    if expected != actual:
        changed = sorted(k for k in expected.keys() | actual.keys()
                         if expected.get(k) != actual.get(k))
        raise ValueError(f"Source files changed ({len(changed)}). First: {changed[0]}. "
                         "Inspect changes and rebuild the manifest before continuing.")
