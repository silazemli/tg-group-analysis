from __future__ import annotations

import threading
from typing import Protocol

from ..classification import ClassificationConfig
from ..logging_setup import configure_logging
from ..redis_queue import RedisQueueError
from .jobs import process_job

logger = configure_logging()


class WorkerQueue(Protocol):
    def dequeue(self, timeout: int = 5) -> int | None: ...

    def enqueue(self, run_id: int) -> None: ...


def run_worker(
    queue: WorkerQueue,
    config: ClassificationConfig,
    stop_event: threading.Event,
) -> None:
    while not stop_event.is_set():
        try:
            run_id = queue.dequeue(timeout=5)
        except RedisQueueError as exc:
            if stop_event.is_set():
                break
            logger.error(
                "Queue connection failed (%s)",
                type(exc).__name__,
                extra={"event": "worker.queue_error"},
            )
            stop_event.wait(2)
            continue

        if run_id is None:
            continue
        if stop_event.is_set():
            try:
                queue.enqueue(run_id)
            except RedisQueueError:
                logger.exception(
                    "Could not return dequeued job during shutdown",
                    extra={"event": "worker.shutdown_requeue_error"},
                )
            break
        process_job(run_id, config)
