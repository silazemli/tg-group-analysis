from __future__ import annotations

from sqlalchemy.exc import SQLAlchemyError

from ..classification import ClassificationConfig
from ..collector import process_collection
from ..logging_setup import configure_logging

logger = configure_logging()


def process_job(run_id: int, config: ClassificationConfig) -> None:
    try:
        process_collection(run_id, config)
    except (
        SQLAlchemyError,
        OSError,
        ValueError,
        TypeError,
        RuntimeError,
    ) as exc:
        logger.exception(
            "Collection job failed (%s)",
            type(exc).__name__,
            extra={"event": "worker.job_error", "task_id": run_id},
        )
