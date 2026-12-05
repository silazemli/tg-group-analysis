from __future__ import annotations

from collections.abc import AsyncIterator, Iterable
from datetime import UTC, datetime, timedelta


class FakeParticipant:
    def __init__(self, telegram_id: int) -> None:
        self.id = telegram_id
        self.first_name = f"User {telegram_id}"
        self.last_name = None
        self.username = f"user_{telegram_id}"
        self.bot = False


class FakeMessage:
    def __init__(self, sender_id: int, text: str, date: datetime) -> None:
        self.sender_id = sender_id
        self.message = text
        self.date = date


class FakeTelegramGateway:
    def __init__(
        self, participant_ids: Iterable[int] = (100001, 100002, 100003)
    ) -> None:
        self.participants: list[FakeParticipant] = [
            FakeParticipant(telegram_id) for telegram_id in participant_ids
        ]

    async def start(self) -> None:
        pass

    async def stop(self) -> None:
        pass

    async def is_user_authorized(self) -> bool:
        return True

    async def iter_participants(self, group_ref: str) -> AsyncIterator[FakeParticipant]:
        for participant in self.participants:
            yield participant

    async def iter_messages(
        self, group_ref: str, limit: int, cutoff: datetime
    ) -> AsyncIterator[FakeMessage]:
        now = datetime.now(UTC)
        for participant in self.participants:
            for index in range(10):
                yield FakeMessage(
                    sender_id=participant.id,
                    text=f"Message {index} from {participant.id}",
                    date=now - timedelta(minutes=index * 5),
                )


class PartialFakeTelegramGateway(FakeTelegramGateway):
    async def iter_participants(self, group_ref: str) -> AsyncIterator[FakeParticipant]:
        yield self.participants[0]
        yield self.participants[1]
        raise OSError("Simulated Telegram connection failure")
