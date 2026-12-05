from __future__ import annotations

import signal
import threading
from types import FrameType

from sqlalchemy.exc import SQLAlchemyError

from ..classification import load_config
from ..logging_setup import configure_logging
from ..redis_queue import RedisQueue, RedisQueueError
from .recovery import recover_pending_jobs
from .runner import run_worker

logger = configure_logging()


def initialize_worker(
    queue: RedisQueue,
    stop_event: threading.Event,
) -> bool:
    while not stop_event.is_set():
        try:
            recover_pending_jobs(queue)
            return True
        except (SQLAlchemyError, RedisQueueError) as exc:
            logger.error(
                "Could not restore pending jobs (%s)",
                type(exc).__name__,
                extra={"event": "worker.recovery_error"},
            )
            stop_event.wait(2)
    return False


def main() -> None:
    config = load_config()
    queue = RedisQueue()
    stop_event = threading.Event()
    previous_handlers = _install_shutdown_handlers(stop_event)
    try:
        logger.info("Collection worker started", extra={"event": "worker.started"})
        if initialize_worker(queue, stop_event):
            run_worker(queue, config, stop_event)
    finally:
        for signum, handler in previous_handlers.items():
            signal.signal(signum, handler)
        logger.info("Collection worker stopped", extra={"event": "worker.stopped"})


def _install_shutdown_handlers(
    stop_event: threading.Event,
) -> dict[signal.Signals, signal.Handlers]:
    previous_handlers: dict[signal.Signals, signal.Handlers] = {}

    def request_shutdown(signum: int, frame: FrameType | None) -> None:
        _ = signum, frame
        stop_event.set()

    for signum in (signal.SIGINT, signal.SIGTERM):
        previous_handlers[signum] = signal.signal(signum, request_shutdown)
    return previous_handlers
