from __future__ import annotations

from dataclasses import dataclass, field

from ..classification import MessageObservation


@dataclass(frozen=True)
class CollectionJob:
    run_id: int
    group_id: int
    group_ref: str
    manual_account_id: int | None = None


@dataclass(frozen=True)
class ParticipantSnapshot:
    telegram_id: str
    first_name: str | None
    last_name: str | None
    username: str | None
    is_bot_api: bool | None


@dataclass
class TelegramCollection:
    participants: list[ParticipantSnapshot] = field(default_factory=list)
    observations: dict[str, list[MessageObservation]] = field(default_factory=dict)
    message_observation_count: int = 0
    participants_complete: bool = False
    messages_complete: bool = False
    processed_messages: int = 0
    telegram_errors: int = 0
    flood_waits: int = 0
    error_message: str | None = None
    group_title: str | None = None
    group_telegram_id: str | None = None
    group_username: str | None = None
