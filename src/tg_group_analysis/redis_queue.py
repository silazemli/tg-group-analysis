import json
import os
import time
import uuid
from dataclasses import dataclass

from redis import Redis
from redis.exceptions import RedisError, ResponseError


@dataclass(frozen=True)
class QueueMessage:
    run_id: int
    message_id: str
    attempt: int


STREAM_NAME = "collection:stream"
CONSUMER_GROUP = "collection:workers"
VISIBILITY_TIMEOUT_MS = 120_000
DELAYED_SET = "collection:delayed"
DEAD_LETTER_STREAM = "collection:dead-letter"
INFLIGHT_HASH = "collection:inflight"
MAX_ATTEMPTS = 5
RETRY_BASE_DELAY_SECONDS = 30
ENQUEUE_SCRIPT = """
if redis.call('HSETNX', KEYS[1], ARGV[1], '1') == 0 then
    return nil
end
return redis.call('XADD', KEYS[2], '*', 'run_id', ARGV[1], 'attempt', ARGV[2])
"""
PROMOTE_DELAYED_SCRIPT = """
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 100)
for _, member in ipairs(due) do
    local event = cjson.decode(member)
    local run_id = tostring(event["run_id"])
    redis.call('XADD', KEYS[2], '*', 'run_id', run_id, 'attempt', tostring(event["attempt"]))
    redis.call('ZREM', KEYS[1], member)
end
return #due
"""
RETRY_SCRIPT = """
local message = cjson.decode(ARGV[2])
redis.call('HDEL', KEYS[3], ARGV[5])
redis.call('ZADD', KEYS[1], ARGV[1], cjson.encode({run_id=message["run_id"], attempt=message["attempt"]}))
redis.call('XACK', KEYS[2], ARGV[3], ARGV[4])
redis.call('XDEL', KEYS[2], ARGV[4])
return 1
"""
DLQ_SCRIPT = """
redis.call('XADD', KEYS[1], '*', 'run_id', ARGV[1], 'attempt', ARGV[2])
redis.call('XACK', KEYS[2], ARGV[3], ARGV[4])
redis.call('XDEL', KEYS[2], ARGV[4])
redis.call('HDEL', KEYS[3], ARGV[1])
return 1
"""
ACK_SCRIPT = """
redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
redis.call('XDEL', KEYS[1], ARGV[2])
redis.call('HDEL', KEYS[2], ARGV[3])
return 1
"""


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
        self.claim_cursor = "0-0"

    def _promote_delayed(self) -> None:
        self.client.eval(
            PROMOTE_DELAYED_SCRIPT,
            2,
            DELAYED_SET,
            STREAM_NAME,
            int(time.time()),
        )

    def _ensure_consumer_group(self) -> None:
        try:
            self.client.xgroup_create(STREAM_NAME, CONSUMER_GROUP, id="0", mkstream=True)
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    def enqueue(self, run_id: int, attempt: int = 1) -> None:
        try:
            self._ensure_consumer_group()
            self.client.eval(
                ENQUEUE_SCRIPT,
                2,
                INFLIGHT_HASH,
                STREAM_NAME,
                str(run_id),
                str(attempt),
            )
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
            self._promote_delayed()
            reclaimed = self.client.xautoclaim(
                STREAM_NAME,
                CONSUMER_GROUP,
                self.consumer,
                min_idle_time=VISIBILITY_TIMEOUT_MS,
                start_id=self.claim_cursor,
                count=1,
            )
            self.claim_cursor, messages, _ = reclaimed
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
            return QueueMessage(
                run_id=int(fields["run_id"]),
                message_id=message_id,
                attempt=int(fields.get("attempt", "1")),
            )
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

    def retry(self, message: QueueMessage, delay_seconds: int) -> None:
        try:
            payload = json.dumps(
                {"run_id": message.run_id, "attempt": message.attempt + 1},
                separators=(",", ":"),
            )
            self.client.eval(
                RETRY_SCRIPT,
                3,
                DELAYED_SET,
                STREAM_NAME,
                INFLIGHT_HASH,
                int(time.time()) + delay_seconds,
                payload,
                CONSUMER_GROUP,
                message.message_id,
                str(message.run_id),
            )
        except RedisError as exc:
            raise RedisQueueError("Could not schedule collection retry") from exc

    def dead_letter(self, message: QueueMessage) -> None:
        try:
            self.client.eval(
                DLQ_SCRIPT,
                3,
                DEAD_LETTER_STREAM,
                STREAM_NAME,
                INFLIGHT_HASH,
                str(message.run_id),
                str(message.attempt),
                CONSUMER_GROUP,
                message.message_id,
            )
        except RedisError as exc:
            raise RedisQueueError("Could not dead-letter collection") from exc

    def acknowledge(self, message: QueueMessage) -> None:
        try:
            self.client.eval(
                ACK_SCRIPT,
                2,
                STREAM_NAME,
                INFLIGHT_HASH,
                CONSUMER_GROUP,
                message.message_id,
                str(message.run_id),
            )
        except RedisError as exc:
            raise RedisQueueError("Could not acknowledge collection") from exc

    def recover(self, run_ids: list[int]) -> None:
        try:
            pending = self.client.xpending_range(
                STREAM_NAME, CONSUMER_GROUP, min="-", max="+", count=10000
            )
            pending_ids = {
                int(self.client.xrange(STREAM_NAME, min=item["message_id"], max=item["message_id"])[0][1]["run_id"])
                for item in pending
            }
            stream_ids = {
                int(fields["run_id"])
                for _, fields in self.client.xrange(STREAM_NAME)
                if "run_id" in fields
            }
            for run_id in run_ids:
                if run_id not in pending_ids and run_id not in stream_ids:
                    self.enqueue(run_id)
        except RedisError as exc:
            raise RedisQueueError("Could not recover collection queue") from exc