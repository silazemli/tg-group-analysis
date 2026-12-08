from __future__ import annotations

import threading
from typing import Protocol

from ..classification import ClassificationConfig
from ..logging_setup import configure_logging
from ..redis_queue import QueueMessage, RedisQueueError
from .jobs import process_job

logger = configure_logging()


class WorkerQueue(Protocol):
    def dequeue(self, timeout: int = 5) -> QueueMessage | None: ...

    def touch(self, message: QueueMessage) -> None: ...

    def acknowledge(self, message: QueueMessage) -> None: ...


def _refresh_visibility(
    queue: WorkerQueue,
    message: QueueMessage,
    stop_event: threading.Event,
) -> None:
    while not stop_event.wait(30):
        try:
            queue.touch(message)
        except RedisQueueError as exc:
            logger.error(
                "Could not extend job visibility (%s)",
                type(exc).__name__,
                extra={"event": "worker.visibility_error", "task_id": message.run_id},
            )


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
            break
        heartbeat_stop = threading.Event()
        heartbeat = threading.Thread(
            target=_refresh_visibility,
            args=(queue, run_id, heartbeat_stop),
            daemon=True,
        )
        heartbeat.start()
        try:
            process_job(run_id.run_id, config)
        except Exception:
            logger.exception(
                "Collection job crashed",
                extra={"event": "worker.job_crash", "task_id": run_id.run_id},
            )
            continue
        finally:
            heartbeat_stop.set()
            heartbeat.join()
        try:
            queue.acknowledge(run_id)
        except RedisQueueError as exc:
            logger.error(
                "Could not acknowledge completed job (%s)",
                type(exc).__name__,
                extra={"event": "worker.acknowledgement_error", "task_id": run_id.run_id},
            )
