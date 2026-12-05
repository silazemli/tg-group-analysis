import os

from redis import Redis
from redis.exceptions import RedisError


class RedisQueueError(RuntimeError):
    pass


class RedisQueue:
    def __init__(self) -> None:
        self.client = Redis.from_url(
            os.getenv("REDIS_URL", "redis://localhost:6379/0"),
            decode_responses=True,
            socket_timeout=10,
        )

    def enqueue(self, run_id: int) -> None:
        try:
            self.client.lpush("collection:queue", run_id)
        except RedisError as exc:
            raise RedisQueueError("Could not enqueue collection") from exc

    def ping(self) -> None:
        try:
            if not self.client.ping():
                raise RedisQueueError("Redis health check failed")
        except RedisError as exc:
            raise RedisQueueError("Could not communicate with Redis") from exc

    def dequeue(self, timeout: int = 5) -> int | None:
        try:
            result = self.client.brpop("collection:queue", timeout=timeout)
            return int(result[1]) if result else None
        except RedisError as exc:
            raise RedisQueueError("Could not dequeue collection") from exc

    def recover(self, run_ids: list[int]) -> None:
        for run_id in run_ids:
            self.enqueue(run_id)