#!/usr/bin/env python3
"""Measure Adwoa's unchanged Pandas report under the supplied limits."""

import argparse
import json
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4


CGROUP = Path("/sys/fs/cgroup")
DATA_ROOT = Path("/home/jovyan/data")
EVIDENCE_DIR = Path("/home/jovyan/work/evidence")
ANALYST_SCRIPT = Path(
    "/home/jovyan/baseline/analyst_promo_report.py"
)


def read_counter(name):
    return (CGROUP / name).read_text().strip()


def memory_events():
    return {
        key: int(value)
        for key, value in (
            line.split()
            for line in read_counter("memory.events").splitlines()
        )
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", required=True)
    args = parser.parse_args()

    dataset = (DATA_ROOT / args.dataset).resolve()

    # Validate inputs before executing the benchmark.
    if not dataset.is_relative_to(DATA_ROOT):
        raise ValueError("Dataset must be inside the raw data directory.")

    if not dataset.is_dir():
        raise FileNotFoundError(dataset)

    if not ANALYST_SCRIPT.is_file():
        raise FileNotFoundError(ANALYST_SCRIPT)

    # Enforce the supplied resource limits.
    memory_limit = int(read_counter("memory.max"))
    swap_limit = int(read_counter("memory.swap.max"))
    quota, period = read_counter("cpu.max").split()

    if (
        memory_limit != 2 * 1024**3
        or swap_limit != 0
        or quota == "max"
        or int(quota) != 2 * int(period)
    ):
        raise RuntimeError("Baseline resource limits do not match the brief.")

    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)

    run_id = uuid4().hex
    prefix = EVIDENCE_DIR / f"pandas_{dataset.name}_{run_id}"

    report_path = prefix.with_suffix(".csv")
    evidence_path = prefix.with_suffix(".json")
    log_path = prefix.with_suffix(".log")

    command = [
        sys.executable,
        str(ANALYST_SCRIPT),
        "--data",
        str(dataset),
        "--out",
        str(report_path),
    ]

    before_events = memory_events()

    evidence = {
        "run_id": run_id,
        "dataset": str(dataset),
        "started_at": datetime.now(timezone.utc).isoformat(),
        "cpu_limit": 2,
        "memory_limit_bytes": memory_limit,
        "swap_limit_bytes": swap_limit,
        "command": command,
        "status": "RUNNING",
    }

    def save_evidence():
        temporary = evidence_path.with_suffix(".tmp")
        temporary.write_text(json.dumps(evidence, indent=2))
        temporary.replace(evidence_path)

    save_evidence()

    print(f"Dataset: {dataset}", flush=True)
    print(f"Evidence: {evidence_path}", flush=True)

    started = time.perf_counter()

    with log_path.open("w") as log:
        process = subprocess.Popen(
            command,
            stdout=log,
            stderr=subprocess.STDOUT,
        )

        while process.poll() is None:
            evidence["peak_memory_bytes"] = int(
                read_counter("memory.peak")
            )
            evidence["elapsed_seconds"] = round(
                time.perf_counter() - started, 3
            )
            save_evidence()
            time.sleep(0.5)

    elapsed = time.perf_counter() - started
    peak = int(read_counter("memory.peak"))
    after_events = memory_events()

    oom_kills = (
        after_events.get("oom_kill", 0)
        - before_events.get("oom_kill", 0)
    )

    report_exists = (
        report_path.is_file()
        and report_path.stat().st_size > 0
    )

    if oom_kills > 0:
        status = "OOM_KILLED"
    elif process.returncode == 0 and report_exists:
        status = "SUCCESS"
    else:
        status = "FAILED"

    evidence.update({
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "elapsed_seconds": round(elapsed, 3),
        "peak_memory_bytes": peak,
        "peak_memory_mib": round(peak / 1024**2, 2),
        "exit_code": process.returncode,
        "oom_kills": oom_kills,
        "report_exists": report_exists,
        "status": status,
    })

    save_evidence()

    print(json.dumps(evidence, indent=2), flush=True)

    return 0 if status == "SUCCESS" else 1


if __name__ == "__main__":
    sys.exit(main())