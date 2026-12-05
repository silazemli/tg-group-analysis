from __future__ import annotations

from ..database import db_session
from ..models import CollectionRun, RunStatus
from ..redis_queue import RedisQueue


def get_pending_run_ids() -> list[int]:
    with db_session() as db:
        return [
            run_id
            for (run_id,) in db.query(CollectionRun.id)
            .filter(CollectionRun.status == RunStatus.queued)
            .all()
        ]


def recover_pending_jobs(queue: RedisQueue) -> None:
    queue.recover(get_pending_run_ids())
