from __future__ import annotations

from datetime import UTC, datetime

from sqlalchemy.exc import SQLAlchemyError

from ..classification import ClassificationConfig
from ..collector import process_collection
from ..database import db_session
from ..logging_setup import configure_logging
from ..models import CollectionRun, RunStatus, TelegramGroup
from ..redis_queue import MAX_ATTEMPTS

logger = configure_logging()


def fail_crashed_job(run_id: int, reason: str) -> None:
    with db_session() as db:
        run = db.get(CollectionRun, run_id)
        if run is None or run.status != RunStatus.running:
            return
        run.status = RunStatus.failed
        run.finished_at = datetime.now(UTC)
        run.error_message = reason[:1000]
        if run.manual_account_id is None:
            group = db.get(TelegramGroup, run.group_id)
            if group is not None:
                group.last_run_status = RunStatus.failed.value


def process_job(
    run_id: int, config: ClassificationConfig, attempt: int
) -> tuple[str, int]:
    effective_attempt = attempt
    try:
        with db_session() as db:
            run = db.get(CollectionRun, run_id)
            if run is None:
                return "done", 0
            effective_attempt = max(attempt, run.attempt_count + 1)
            run.attempt_count = effective_attempt
            db.commit()
        claimed = process_collection(run_id, config)
        if not claimed:
            return "done", 0
        with db_session() as db:
            run = db.get(CollectionRun, run_id)
            if run is None or run.status in (RunStatus.completed, RunStatus.partial):
                return "done", run.attempt_count if run is not None else 0
            if run.status == RunStatus.failed:
                run.attempt_count = max(run.attempt_count, effective_attempt)
                if effective_attempt >= MAX_ATTEMPTS:
                    db.commit()
                    return "dead", max(run.attempt_count, effective_attempt)
                run.status = RunStatus.queued
                run.started_at = None
                run.finished_at = None
                if run.manual_account_id is None:
                    group = db.get(TelegramGroup, run.group_id)
                    if group is not None:
                        group.last_run_status = RunStatus.queued.value
                db.commit()
                return "retry", run.attempt_count
            if run.status != RunStatus.running:
                return "done", run.attempt_count
            if effective_attempt >= MAX_ATTEMPTS:
                run.status = RunStatus.failed
                run.finished_at = datetime.now(UTC)
                run.error_message = "Maximum collection attempts exceeded"
                db.commit()
                return "dead", max(run.attempt_count, effective_attempt)
            run.status = RunStatus.queued
            run.started_at = None
            if run.manual_account_id is None:
                group = db.get(TelegramGroup, run.group_id)
                if group is not None:
                    group.last_run_status = RunStatus.queued.value
            db.commit()
            return "retry", run.attempt_count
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
                run.attempt_count = max(run.attempt_count, effective_attempt)
                if effective_attempt >= MAX_ATTEMPTS:
                    if run.manual_account_id is None:
                        group = db.get(TelegramGroup, run.group_id)
                        if group is not None:
                            group.last_run_status = RunStatus.failed.value
                    db.commit()
                    return "dead", max(run.attempt_count, effective_attempt)
                run.status = RunStatus.queued
                run.started_at = None
                if run.manual_account_id is None:
                    group = db.get(TelegramGroup, run.group_id)
                    if group is not None:
                        group.last_run_status = RunStatus.queued.value
                db.commit()
                return "retry", max(run.attempt_count, effective_attempt)
        return "done", 0
