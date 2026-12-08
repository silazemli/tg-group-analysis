from __future__ import annotations

from datetime import UTC, datetime

from sqlalchemy.exc import SQLAlchemyError

from ..classification import ClassificationConfig
from ..collector import process_collection
from ..database import db_session
from ..logging_setup import configure_logging
from ..models import CollectionRun, RunStatus, TelegramGroup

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
        with db_session() as db:
            run = db.get(CollectionRun, run_id)
            if run is not None and run.status == RunStatus.running:
                run.status = RunStatus.failed
                run.finished_at = datetime.now(UTC)
                if run.started_at is not None:
                    run.duration_seconds = max(
                        0.0, (run.finished_at - run.started_at).total_seconds()
                    )
                run.error_message = f"Worker job failed ({type(exc).__name__})"
                if run.manual_account_id is None:
                    group = db.get(TelegramGroup, run.group_id)
                    if group is not None:
                        group.last_run_status = RunStatus.failed.value
