from __future__ import annotations

from ..database import db_session
from ..models import CollectionRun, RunStatus, TelegramGroup
from ..redis_queue import MAX_ATTEMPTS, RedisQueue


def recover_pending_jobs(queue: RedisQueue) -> None:
    with db_session() as db:
        interrupted_runs = (
            db.query(CollectionRun)
            .filter(
                CollectionRun.status == RunStatus.running,
                CollectionRun.attempt_count < MAX_ATTEMPTS,
            )
            .with_for_update()
            .all()
        )
        for run in interrupted_runs:
            run.status = RunStatus.queued
            run.started_at = None
            run.finished_at = None
            run.duration_seconds = 0
            run.error_message = None
            if run.manual_account_id is None:
                group = db.get(TelegramGroup, run.group_id)
                if group is not None:
                    group.last_run_status = RunStatus.queued.value

        db.flush()
        exhausted_runs = (
            db.query(CollectionRun)
            .filter(
                CollectionRun.status == RunStatus.running,
                CollectionRun.attempt_count >= MAX_ATTEMPTS,
            )
            .with_for_update()
            .all()
        )
        for run in exhausted_runs:
            run.status = RunStatus.failed
            run.finished_at = run.started_at
            run.error_message = "Maximum collection attempts exceeded"
            if run.manual_account_id is None:
                group = db.get(TelegramGroup, run.group_id)
                if group is not None:
                    group.last_run_status = RunStatus.failed.value
        queued_run_ids = [
            run_id
            for (run_id,) in db.query(CollectionRun.id)
            .filter(CollectionRun.status == RunStatus.queued)
            .all()
        ]
        db.commit()

    queue.recover(queued_run_ids)
