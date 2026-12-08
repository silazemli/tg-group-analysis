import threading
from datetime import UTC, datetime

from tg_group_analysis.classification import load_config
from tg_group_analysis.database import db_session
from tg_group_analysis.models import CollectionRun, RunStatus, TelegramGroup
from tg_group_analysis.worker import recovery, runner


def test_worker_finishes_current_job_then_stops(monkeypatch):
    stop_event = threading.Event()
    dequeued = []
    processed = []
    acknowledged = []

    class FakeQueue:
        def dequeue(self, timeout):
            dequeued.append(timeout)
            return runner.QueueMessage(run_id=17, message_id="1-0", attempt=1)

        def touch(self, message):
            _ = message

        def acknowledge(self, message):
            acknowledged.append(message.message_id)

        def retry(self, message, delay_seconds):
            _ = message, delay_seconds

        def dead_letter(self, message):
            _ = message

    def process_job(run_id, _config, attempt):
        _ = _config, attempt
        processed.append(run_id)
        stop_event.set()
        return "done", 1

    monkeypatch.setattr(runner, "process_job", process_job)

    runner.run_worker(FakeQueue(), config=load_config(), stop_event=stop_event)

    assert dequeued == [5]
    assert processed == [17]
    assert acknowledged == ["1-0"]


def test_recovery_requeues_queued_and_interrupted_runs():
    with db_session() as db:
        group = TelegramGroup(title="Worker recovery test")
        db.add(group)
        db.flush()
        group_id = group.id
        queued = CollectionRun(group_id=group_id, status=RunStatus.queued)
        interrupted = CollectionRun(
            group_id=group_id,
            status=RunStatus.running,
            started_at=datetime.now(UTC),
        )
        db.add_all([queued, interrupted])
        db.commit()
        queued_id = queued.id
        interrupted_id = interrupted.id

    recovered = []

    class FakeQueue:
        def recover(self, run_ids):
            recovered.extend(run_ids)

    try:
        recovery.recover_pending_jobs(FakeQueue())
        assert set(recovered) == {queued_id, interrupted_id}

        with db_session() as db:
            interrupted = db.get(CollectionRun, interrupted_id)
            assert interrupted is not None
            assert interrupted.status == RunStatus.queued
            assert interrupted.started_at is None
            group = db.get(TelegramGroup, group_id)
            assert group is not None
            assert group.last_run_status == RunStatus.queued.value
    finally:
        with db_session() as db:
            group = db.get(TelegramGroup, group_id)
            if group:
                db.delete(group)
            db.commit()


def test_worker_leaves_job_unacknowledged_if_shutdown_arrives_during_dequeue():
    stop_event = threading.Event()
    acknowledged = []

    class FakeQueue:
        def dequeue(self, timeout):
            assert timeout == 5
            stop_event.set()
            return runner.QueueMessage(run_id=23, message_id="2-0", attempt=1)

        def touch(self, message):
            _ = message

        def acknowledge(self, message):
            acknowledged.append(message.run_id)

        def retry(self, message, delay_seconds):
            _ = message, delay_seconds

        def dead_letter(self, message):
            _ = message

    runner.run_worker(FakeQueue(), config=load_config(), stop_event=stop_event)

    assert acknowledged == []
