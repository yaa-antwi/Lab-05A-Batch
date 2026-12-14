"""Smoke checks for jobs/01_profile_source_data.py on a tiny, known dataset.

Run: python work/tests/test_01_profile_source_data.py
"""
import contextlib
import importlib.util
import io
import sys
import tempfile
from pathlib import Path

WORK_FOLDER = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORK_FOLDER))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from data_factory import write_tiny_dataset

spec = importlib.util.spec_from_file_location("profile_job", WORK_FOLDER / "jobs/01_profile_source_data.py")
profile_job = importlib.util.module_from_spec(spec)
spec.loader.exec_module(profile_job)


def run_and_capture(data_folder, log_folder, only_sections=None):
    printed = io.StringIO()
    with contextlib.redirect_stdout(printed):
        profile_job.run_profile(str(data_folder), log_folder=str(log_folder), spark_master="local[1]",
                                only_sections=only_sections)
    return printed.getvalue()


def test_all_sections_run_and_known_counts_appear():
    with tempfile.TemporaryDirectory() as folder:
        data_folder, log_folder = Path(folder) / "data", Path(folder) / "logs"
        write_tiny_dataset(data_folder)
        output = run_and_capture(data_folder, log_folder)
        for section_number in range(1, 11):
            assert f"## {section_number}. " in output, f"section {section_number} missing"
        assert "| clickstream_legacy | 3 | 1 |" in output
        assert "| orders_platform | 3 | 1 |" in output
        assert "| 6 | 1 | 5 |" in output, "6 events sharing one event_id should show 5 surplus rows"
        (log_file,) = list(log_folder.glob("*.log"))
        text = log_file.read_text()
        assert "STATUS=SUCCESS" in text and "RUN_ID=" in text and "SECTION profile_inventory" in text


def test_a_changed_csv_header_stops_the_run_and_is_logged():
    with tempfile.TemporaryDirectory() as folder:
        data_folder, log_folder = Path(folder) / "data", Path(folder) / "logs"
        write_tiny_dataset(data_folder)
        corrections_file = data_folder / "corrections/finance_corrections.csv"
        corrections_file.write_text(corrections_file.read_text().replace("correct_discount_ghs", "corrected_discount"))
        try:
            run_and_capture(data_folder, log_folder, only_sections=["profile_inventory"])
        except Exception:
            pass
        else:
            raise AssertionError("a changed CSV header was accepted")
        (log_file,) = list(log_folder.glob("*.log"))
        assert "STATUS=FAILED" in log_file.read_text()


def test_bad_input_is_refused_before_any_work():
    with tempfile.TemporaryDirectory() as folder:
        for arguments in [dict(data_folder=Path(folder) / "does_not_exist"),
                          dict(data_folder=folder, only_sections=["no_such_section"])]:
            try:
                run_and_capture(arguments.pop("data_folder"), Path(folder) / "logs", **arguments)
            except SystemExit:
                pass
            else:
                raise AssertionError(f"{arguments} was not refused")


if __name__ == "__main__":
    for check in (test_all_sections_run_and_known_counts_appear, test_a_changed_csv_header_stops_the_run_and_is_logged,
                  test_bad_input_is_refused_before_any_work):
        check()
        print(f"PASS {check.__name__}")
