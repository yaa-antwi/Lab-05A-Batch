"""One log file per job run, ending in exactly one STATUS line.

Each run has a unique ID in its filename and first log line.
A killed run has no STATUS line.
"""

import logging
import time
import uuid

from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

from common.config import LOG_DIR


@contextmanager
def run_log(job_name, log_folder=None, **parameters):
    """Log one job execution and its final status."""
    log_folder = Path(log_folder or LOG_DIR)
    log_folder.mkdir(parents=True, exist_ok=True)

    run_id = (
        f"{datetime.now():%Y%m%d_%H%M%S}_"
        f"{uuid.uuid4().hex[:6]}"
    )

    log_path = log_folder / f"{job_name}_{run_id}.log"

    logger = logging.getLogger(f"{job_name}_{run_id}")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    logger.run_id = run_id

    formatter = logging.Formatter("%(asctime)s %(message)s")

    file_handler = logging.FileHandler(log_path, encoding="utf-8")
    file_handler.setFormatter(formatter)

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)

    logger.addHandler(file_handler)
    logger.addHandler(console_handler)

    start_time = time.monotonic()

    try:
        logger.info(
            "JOB=%s RUN_ID=%s PARAMETERS=%s",
            job_name,
            run_id,
            parameters,
        )

        yield logger

    except Exception as error:
        duration = time.monotonic() - start_time

        logger.info(
            "STATUS=FAILED DURATION_SECONDS=%.1f ERROR=%s: %s",
            duration,
            type(error).__name__,
            error,
        )
        raise

    else:
        duration = time.monotonic() - start_time

        logger.info(
            "STATUS=SUCCESS DURATION_SECONDS=%.1f",
            duration,
        )

    finally:
        for handler in list(logger.handlers):
            handler.flush()
            handler.close()
            logger.removeHandler(handler)
