import os
import uuid
from dataclasses import dataclass

from redis import Redis
from redis.exceptions import RedisError, ResponseError


@dataclass(frozen=True)
class QueueMessage:
    run_id: int
    message_id: str


STREAM_NAME = "collection:stream"
CONSUMER_GROUP = "collection:workers"
VISIBILITY_TIMEOUT_MS = 120_000


class RedisQueueError(RuntimeError):
    pass


class RedisQueue:
    def __init__(self) -> None:
        self.client = Redis.from_url(
            os.getenv("REDIS_URL", "redis://localhost:6379/0"),
            decode_responses=True,
            socket_timeout=10,
        )
        self.consumer = f"worker-{uuid.uuid4()}"

    def _ensure_consumer_group(self) -> None:
        try:
            self.client.xgroup_create(STREAM_NAME, CONSUMER_GROUP, id="0", mkstream=True)
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    def enqueue(self, run_id: int) -> None:
        try:
            self._ensure_consumer_group()
            self.client.xadd(STREAM_NAME, {"run_id": str(run_id)})
        except RedisError as exc:
            raise RedisQueueError("Could not enqueue collection") from exc

    def ping(self) -> None:
        try:
            if not self.client.ping():
                raise RedisQueueError("Redis health check failed")
        except RedisError as exc:
            raise RedisQueueError("Could not communicate with Redis") from exc

    def dequeue(self, timeout: int = 5) -> QueueMessage | None:
        try:
            self._ensure_consumer_group()
            reclaimed = self.client.xautoclaim(
                STREAM_NAME,
                CONSUMER_GROUP,
                self.consumer,
                min_idle_time=VISIBILITY_TIMEOUT_MS,
                start_id="0-0",
                count=1,
            )
            messages = reclaimed[1]
            if not messages:
                response = self.client.xreadgroup(
                    CONSUMER_GROUP,
                    self.consumer,
                    {STREAM_NAME: ">"},
                    count=1,
                    block=timeout * 1000,
                )
                messages = response[0][1] if response else []
            if not messages:
                return None
            message_id, fields = messages[0]
            return QueueMessage(run_id=int(fields["run_id"]), message_id=message_id)
        except RedisError as exc:
            raise RedisQueueError("Could not dequeue collection") from exc

    def touch(self, message: QueueMessage) -> None:
        try:
            self.client.xclaim(
                STREAM_NAME,
                CONSUMER_GROUP,
                self.consumer,
                min_idle_time=0,
                message_ids=[message.message_id],
                idle=0,
                justid=True,
            )
        except RedisError as exc:
            raise RedisQueueError("Could not extend collection visibility") from exc

    def acknowledge(self, message: QueueMessage) -> None:
        try:
            self.client.xack(STREAM_NAME, CONSUMER_GROUP, message.message_id)
            self.client.xdel(STREAM_NAME, message.message_id)
        except RedisError as exc:
            raise RedisQueueError("Could not acknowledge collection") from exc

    def recover(self, run_ids: list[int]) -> None:
        for run_id in run_ids:
            self.enqueue(run_id)