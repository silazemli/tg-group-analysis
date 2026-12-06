from __future__ import annotations

import os
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Protocol

from telethon import TelegramClient, utils

_NUMERIC_REF = re.compile(r"-?\d+")


@dataclass(frozen=True)
class GroupInfo:
    telegram_id: str
    title: str | None
    username: str | None
    is_broadcast: bool


class TelegramGatewayConfigurationError(ValueError):
    pass


class TelegramGateway(Protocol):
    async def start(self) -> None: ...

    async def stop(self) -> None: ...

    async def is_user_authorized(self) -> bool: ...

    async def iter_participants(self, group_ref: str): ...

    async def iter_messages(self, group_ref: str, limit: int, cutoff: datetime): ...

    async def resolve_account(self, telegram_id: str): ...

    async def resolve_group(self, group_ref: str) -> GroupInfo: ...


def to_peer(group_ref: str | int) -> str | int:
    ref = str(group_ref).strip()
    return int(ref) if _NUMERIC_REF.fullmatch(ref) else ref


class TelethonGateway:
    def __init__(self, api_id: int, api_hash: str, session_path: str):
        self.client = TelegramClient(session_path, api_id, api_hash)

    @classmethod
    def from_environment(cls) -> TelethonGateway:
        api_id_value = os.getenv("TG_API_ID")
        api_hash = os.getenv("TG_API_HASH")
        if not api_id_value or not api_hash:
            raise TelegramGatewayConfigurationError(
                "Telegram API credentials are not configured"
            )
        try:
            api_id = int(api_id_value)
        except ValueError as exc:
            raise TelegramGatewayConfigurationError(
                "Telegram API ID is invalid"
            ) from exc
        session_path = os.getenv("TG_SESSION", "/data/telegram.session")
        return cls(api_id, api_hash, session_path)

    async def start(self) -> None:
        await self.client.connect()

    async def stop(self) -> None:
        await self.client.disconnect()

    async def is_user_authorized(self) -> bool:
        return await self.client.is_user_authorized()

    async def resolve_group(self, group_ref: str) -> GroupInfo:
        peer = to_peer(group_ref)
        try:
            entity = await self.client.get_entity(peer)
        except ValueError:
            # Numeric IDs resolve only for entities already known to the session.
            await self.client.get_dialogs()
            entity = await self.client.get_entity(peer)
        return GroupInfo(
            telegram_id=str(utils.get_peer_id(entity)),
            title=getattr(entity, "title", None),
            username=getattr(entity, "username", None),
            is_broadcast=bool(getattr(entity, "broadcast", False)),
        )

    async def iter_participants(self, group_ref: str):
        async for participant in self.client.iter_participants(to_peer(group_ref)):
            yield participant

    async def resolve_account(self, group_ref: str, telegram_id: str):
        target_id = int(telegram_id)
        async for participant in self.iter_participants(group_ref):
            if participant.id == target_id:
                return participant
        raise ValueError("Account is not a participant of the target group")

    async def iter_messages(self, group_ref: str, limit: int, cutoff: datetime):
        async for message in self.client.iter_messages(to_peer(group_ref), limit=limit):
            message_date = message.date
            if message_date.tzinfo is None:
                message_date = message_date.replace(tzinfo=UTC)
            if message_date < cutoff:
                break
            yield message
