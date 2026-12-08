from __future__ import annotations

import threading
from typing import Protocol

from ..classification import ClassificationConfig
from ..logging_setup import configure_logging
from ..redis_queue import (
    MAX_ATTEMPTS,
    RETRY_BASE_DELAY_SECONDS,
    QueueMessage,
    RedisQueueError,
)
from .jobs import fail_crashed_job, process_job

logger = configure_logging()


class WorkerQueue(Protocol):
    def dequeue(self, timeout: int = 5) -> QueueMessage | None: ...

    def touch(self, message: QueueMessage) -> None: ...

    def acknowledge(self, message: QueueMessage) -> None: ...

    def retry(self, message: QueueMessage, delay_seconds: int) -> None: ...

    def dead_letter(self, message: QueueMessage) -> None: ...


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
            message = queue.dequeue(timeout=5)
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

        if message is None:
            continue
        if stop_event.is_set():
            break
        run_id = message
        heartbeat_stop = threading.Event()
        heartbeat = threading.Thread(
            target=_refresh_visibility,
            args=(queue, run_id, heartbeat_stop),
            daemon=True,
        )
        heartbeat.start()
        try:
            outcome, attempt_count = process_job(run_id.run_id, config, run_id.attempt)
        except Exception:
            logger.exception(
                "Collection job crashed",
                extra={"event": "worker.job_crash", "task_id": run_id.run_id},
            )
            outcome = "dead"
            attempt_count = MAX_ATTEMPTS
            try:
                fail_crashed_job(run_id.run_id, "Unexpected worker error")
            except Exception:
                logger.exception(
                    "Could not mark crashed job failed",
                    extra={"event": "worker.job_failure_update_error", "task_id": run_id.run_id},
                )
                outcome = "retry"
        finally:
            heartbeat_stop.set()
            heartbeat.join()
        try:
            if outcome == "dead" or (outcome == "retry" and attempt_count >= MAX_ATTEMPTS):
                queue.dead_letter(run_id)
            elif outcome == "retry":
                delay = RETRY_BASE_DELAY_SECONDS * (2 ** max(0, attempt_count - 1))
                queue.retry(run_id, delay)
            else:
                queue.acknowledge(run_id)
        except RedisQueueError as exc:
            logger.error(
                "Could not finalize queue message (%s)",
                type(exc).__name__,
                extra={"event": "worker.acknowledgement_error", "task_id": run_id.run_id},
            )
