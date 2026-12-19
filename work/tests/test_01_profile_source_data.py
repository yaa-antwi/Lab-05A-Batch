"""Exercise Job 01 with temporary exports and logs inside the Spark container."""
import importlib.util
import io
import sys
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

WORK = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORK))
sys.path.insert(0, str(WORK / "tests"))

from common.export_contract import SchemaContractError
from data_factory import write_tiny_dataset

JOB = WORK / "jobs" / "01_profile_source_data.py"
spec = importlib.util.spec_from_file_location("profile_job", JOB)
job = importlib.util.module_from_spec(spec)
spec.loader.exec_module(job)


class ProfileTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.data = Path(temp.name) / "data"
        self.logs = Path(temp.name) / "logs"

    def run_job(self):
        output = io.StringIO()
        with patch.object(job.config, "LOG_DIR", self.logs), \
                patch.object(sys, "argv", [str(JOB), str(self.data)]), \
                redirect_stdout(output):
            job.main()
        return output.getvalue()

    def check_status(self, status):
        logs = list(self.logs.glob("*.log"))
        self.assertEqual(len(logs), 1)
        text = logs[0].read_text(encoding="utf-8")
        self.assertIn("RUN_ID=", text)
        self.assertEqual(text.count("STATUS="), 1)
        self.assertIn(f"STATUS={status}", text.splitlines()[-1])
        return text

    def test_profile_all_sources(self):
        write_tiny_dataset(self.data)
        output = self.run_job()
        counts = {
            "legacy_clickstream": 3, "platform_clickstream": 3,
            "legacy_orders": 3, "platform_orders": 3,
            "products": 3, "promotions": 1, "finance_corrections": 2,
        }
        for source, count in counts.items():
            self.assertIn(f"## {source}: inventory\n- Total rows: {count}\n", output)
        self.assertIn("## Cross-source relationships", output)
        self.assertIn("JOB 01 PROFILING STEPS COMPLETED", self.check_status("SUCCESS"))

    def test_changed_finance_header(self):
        write_tiny_dataset(self.data)
        csv = self.data / "corrections" / "finance_corrections.csv"
        csv.write_text(csv.read_text(encoding="utf-8").replace(
            "correct_discount_ghs", "corrected_discount", 1), encoding="utf-8")
        with self.assertRaisesRegex(SchemaContractError, "corrected_discount"):
            self.run_job()
        self.assertIn("corrected_discount", self.check_status("FAILED"))

    def test_missing_data_root(self):
        with self.assertRaisesRegex(SchemaContractError, "No files found"):
            self.run_job()
        self.assertIn("No files found", self.check_status("FAILED"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
