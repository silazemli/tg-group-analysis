import threading

from tg_group_analysis.classification import load_config
from tg_group_analysis.worker import runner


def test_worker_finishes_current_job_then_stops(monkeypatch):
    stop_event = threading.Event()
    dequeued = []
    processed = []

    class FakeQueue:
        def dequeue(self, timeout):
            dequeued.append(timeout)
            return 17

    def process_job(run_id, _config):
        _ = _config
        processed.append(run_id)
        stop_event.set()

    monkeypatch.setattr(runner, "process_job", process_job)

    runner.run_worker(FakeQueue(), config=load_config(), stop_event=stop_event)

    assert dequeued == [5]
    assert processed == [17]


def test_worker_requeues_job_if_shutdown_arrives_during_dequeue():
    stop_event = threading.Event()
    requeued = []

    class FakeQueue:
        def dequeue(self, timeout):
            assert timeout == 5
            stop_event.set()
            return 23

        def enqueue(self, run_id):
            requeued.append(run_id)

    runner.run_worker(FakeQueue(), config=load_config(), stop_event=stop_event)

    assert requeued == [23]
