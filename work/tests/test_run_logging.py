"""Checks for common/run_logging.py.

Run: python work/tests/test_run_logging.py
"""

import signal
import subprocess
import sys
import tempfile
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.run_logging import run_log


class InputRejected(Exception):
    """A made-up error for testing failure logging."""


def log_files_in(log_folder):
    return sorted(Path(log_folder).glob("*.log"))


def test_success_writes_one_success_line_with_run_id_and_duration():
    with tempfile.TemporaryDirectory() as log_folder:
        with run_log(
            "demo_job",
            log_folder=log_folder,
            month="2025-01",
        ) as logger:
            logger.info("doing work")

        (log_file,) = log_files_in(log_folder)
        text = log_file.read_text(encoding="utf-8")

        assert text.count("STATUS=") == 1
        assert "STATUS=SUCCESS" in text
        assert "JOB=demo_job" in text
        assert "2025-01" in text
        assert f"RUN_ID={logger.run_id}" in text
        assert logger.run_id in log_file.name
        assert "DURATION_SECONDS=" in text


def test_failure_keeps_the_original_exception_and_records_failure():
    with tempfile.TemporaryDirectory() as log_folder:
        try:
            with run_log("demo_job", log_folder=log_folder):
                raise InputRejected("bad input")
        except InputRejected as caught:
            assert str(caught) == "bad input"
        else:
            raise AssertionError("The error was swallowed")

        (log_file,) = log_files_in(log_folder)
        text = log_file.read_text(encoding="utf-8")

        assert text.count("STATUS=") == 1
        assert "STATUS=FAILED" in text
        assert "STATUS=SUCCESS" not in text
        assert "InputRejected: bad input" in text
        assert "DURATION_SECONDS=" in text


def test_runs_never_share_or_overwrite_a_log_file():
    with tempfile.TemporaryDirectory() as log_folder:
        run_ids = []

        for job_name in ["job_a", "job_a", "job_b"]:
            with run_log(job_name, log_folder=log_folder) as logger:
                run_ids.append(logger.run_id)

        assert len(set(run_ids)) == 3

        names = [file.name for file in log_files_in(log_folder)]

        assert len(names) == 3
        assert sum(name.startswith("job_a_") for name in names) == 2
        assert sum(name.startswith("job_b_") for name in names) == 1


def test_a_process_killed_by_sigkill_has_no_status_line():
    with tempfile.TemporaryDirectory() as log_folder:
        child_code = (
            "import os, signal, sys\n"
            f"sys.path.insert(0, {str(Path(__file__).resolve().parents[1])!r})\n"
            "from common.run_logging import run_log\n"
            f"context = run_log('killed_job', log_folder={log_folder!r})\n"
            "context.__enter__()\n"
            "os.kill(os.getpid(), signal.SIGKILL)\n"
        )

        result = subprocess.run([sys.executable, "-c", child_code])

        assert result.returncode == -signal.SIGKILL

        (log_file,) = log_files_in(log_folder)
        text = log_file.read_text(encoding="utf-8")

        assert "JOB=killed_job" in text
        assert "STATUS=" not in text


if __name__ == "__main__":
    checks = [
        test_success_writes_one_success_line_with_run_id_and_duration,
        test_failure_keeps_the_original_exception_and_records_failure,
        test_runs_never_share_or_overwrite_a_log_file,
        test_a_process_killed_by_sigkill_has_no_status_line,
    ]

    for check in checks:
        check()
        print(f"PASS {check.__name__}")

    print(f"\nAll {len(checks)} checks passed.")
