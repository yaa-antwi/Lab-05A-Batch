"""Offline runner and inventory tests. No Spark session, live writes or dependencies."""
from pathlib import Path
import sys
import tempfile
import unittest

WORK = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORK))
from jobs.run_pipeline import arguments, pinned, verdict
from common.inventory import inventory, check_inventory


class TestPipeline(unittest.TestCase):
    def test_strict_thresholds(self):
        for mode, ceiling in [("month", 180), ("full", 1200)]:
            self.assertEqual(verdict(mode, True, ceiling - 0.001, True, True), "UNDER")
            self.assertEqual(verdict(mode, True, ceiling, True, True), "MISSED")
            self.assertEqual(verdict(mode, True, 10, False, True), "FAILED")
            self.assertEqual(verdict(mode, True, 10, True, False), "LIMITS_UNCONFIRMED")

    def test_defaults_are_safe(self):
        args = arguments(["month", "2025-03"])
        self.assertFalse(args.apply)
        self.assertFalse(args.live)
        self.assertEqual(verdict("month", False, 100, True, True), "DRY_RUN")
        for mode in ("manifest", "verify"):
            self.assertEqual(verdict(mode, False, 1, True, True), "UNTIMED_TARGET")

    def test_limits(self):
        limits = {"cpu.max": "400000 100000", "memory.max": str(6 * 1024**3),
                  "memory.swap.max": "0"}
        self.assertTrue(pinned(limits))
        for key in limits:
            self.assertFalse(pinned({**limits, key: "max"}))

    def test_stale_inventory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ("clickstream/year=2024/month=10/a.parquet",
                         "clickstream/ingest_date=2025-08-01/b.parquet",
                         "orders/export_date=2025-08-02/o.parquet",
                         "reference/products.parquet", "reference/promotions.csv",
                         "corrections/finance_corrections.csv"):
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b"inventory fixture")
            expected = inventory(root)
            check_inventory(expected, inventory(root))
            path.write_bytes(b"changed")
            with self.assertRaises(ValueError):
                check_inventory(expected, inventory(root))
            (root / "new.parquet").touch()
            with self.assertRaises(ValueError):
                inventory(root)


if __name__ == "__main__":
    unittest.main(verbosity=2)
