from __future__ import annotations

import os
from collections import defaultdict
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime, timedelta
from typing import Protocol

from telethon.errors import FloodWaitError, RPCError

from ..classification import CollectionConfig, MessageObservation
from ..logging_setup import configure_logging
from ..telegram import (
    TelegramGatewayConfigurationError,
    TelethonGateway,
)
from .types import ParticipantSnapshot, TelegramCollection

logger = configure_logging()


class TelegramParticipantProtocol(Protocol):
    id: int
    first_name: str | None
    last_name: str | None
    username: str | None
    bot: bool | None


class TelegramMessageProtocol(Protocol):
    sender_id: int | None
    message: str | None
    date: datetime


class CollectionGateway(Protocol):
    async def start(self) -> None: ...

    async def stop(self) -> None: ...

    async def is_user_authorized(self) -> bool: ...

    def iter_participants(
        self, group_ref: str
    ) -> AsyncIterator[TelegramParticipantProtocol]: ...

    def iter_messages(
        self, group_ref: str, limit: int, cutoff: datetime
    ) -> AsyncIterator[TelegramMessageProtocol]: ...


GatewayFactory = Callable[[], CollectionGateway]


class ObservedTelegramGateway(Protocol):
    client: object

    async def start(self) -> None: ...

    async def stop(self) -> None: ...

    async def iter_messages(self, group_ref: str, limit: int, cutoff: datetime): ...

    async def resolve_account(
        self, group_ref: str, telegram_id: str
    ) -> ParticipantSnapshot: ...


async def collect_observed_account(
    group_ref: str,
    telegram_id: str,
    config: CollectionConfig,
) -> TelegramCollection:
    result = TelegramCollection()
    api_id_value = os.getenv("TG_API_ID")
    api_hash = os.getenv("TG_API_HASH")
    session_path = os.getenv("TG_SESSION", "/data/telegram.session")
    if not api_id_value or not api_hash:
        result.telegram_errors = 1
        result.error_message = "Telegram API credentials are not configured"
        return result
    try:
        api_id = int(api_id_value)
    except ValueError:
        result.telegram_errors = 1
        result.error_message = "Telegram API ID is invalid"
        return result

    gateway: ObservedTelegramGateway = TelethonGateway(api_id, api_hash, session_path)
    started = False
    try:
        await gateway.start()
        started = True
        if not await gateway.client.is_user_authorized():
            result.telegram_errors = 1
            result.error_message = "Telegram session is not authorized"
            return result
        cutoff = datetime.now(UTC) - timedelta(days=config.observation_days)
        try:
            participant = await gateway.resolve_account(group_ref, telegram_id)
            result.participants = [
                ParticipantSnapshot(
                    telegram_id=str(participant.id),
                    first_name=participant.first_name,
                    last_name=participant.last_name,
                    username=participant.username,
                    is_bot_api=participant.bot,
                )
            ]
        except FloodWaitError as exc:
            result.flood_waits += 1
            result.telegram_errors += 1
            result.error_message = f"Telegram ограничил разрешение аккаунта; повторите через {exc.seconds} с"
            return result
        except (RPCError, ValueError, TypeError, OSError) as exc:
            result.telegram_errors += 1
            result.error_message = (
                f"Аккаунт недоступен через Telegram API ({type(exc).__name__})"
            )
            logger.warning(
                "Observed account is unavailable (%s)",
                type(exc).__name__,
                extra={"event": "observation.account_unavailable"},
            )
            return result

        observations: list[MessageObservation] = []
        try:
            async for message in gateway.iter_messages(
                group_ref, limit=config.max_messages, cutoff=cutoff
            ):
                if message.sender_id == int(telegram_id):
                    message_date = message.date
                    if message_date.tzinfo is None:
                        message_date = message_date.replace(tzinfo=UTC)
                    if message_date >= cutoff:
                        observations.append(
                            MessageObservation(message.message or "", message_date)
                        )
                        result.processed_messages += 1
            result.messages_complete = True
        except FloodWaitError as exc:
            result.flood_waits += 1
            result.telegram_errors += 1
            result.error_message = (
                f"Telegram ограничил чтение сообщений; повторите через {exc.seconds} с"
            )
        except (RPCError, ValueError, OSError, TimeoutError) as exc:
            result.telegram_errors += 1
            result.error_message = (
                f"Не удалось получить сообщения аккаунта ({type(exc).__name__})"
            )
        result.observations[telegram_id] = observations
        result.message_observation_count = len(observations)
        return result
    except FloodWaitError as exc:
        result.flood_waits += 1
        result.telegram_errors += 1
        result.error_message = (
            f"Telegram ограничил подключение; повторите через {exc.seconds} с"
        )
        return result
    except (RPCError, ValueError, OSError, RuntimeError) as exc:
        result.telegram_errors += 1
        result.error_message = (
            f"Аккаунт недоступен через Telegram API ({type(exc).__name__})"
        )
        return result
    finally:
        if started:
            await gateway.stop()


async def collect_telegram(
    group_ref: str,
    config: CollectionConfig,
    gateway_factory: GatewayFactory = TelethonGateway.from_environment,
) -> TelegramCollection:
    result = TelegramCollection()
    gateway: CollectionGateway | None = None
    gateway_started = False
    try:
        gateway = gateway_factory()
        await gateway.start()
        gateway_started = True
        if not await gateway.is_user_authorized():
            result.telegram_errors = 1
            result.error_message = "Telegram session is not authorized"
            return result

        resolve_group = getattr(gateway, "resolve_group", None)
        if resolve_group is not None:
            try:
                info = await resolve_group(group_ref)
            except FloodWaitError:
                raise
            except (RPCError, ValueError, TypeError, OSError) as exc:
                _record_collection_error(
                    result,
                    f"Группа недоступна через Telegram API ({type(exc).__name__})",
                )
                logger.error(
                    "Telegram group is unavailable (%s)",
                    type(exc).__name__,
                    extra={"event": "telegram.error"},
                )
                return result
            if info.is_broadcast:
                _record_collection_error(
                    result,
                    "Указан канал, а не супергруппа: участники недоступны",
                )
                return result
            result.group_title = info.title
            result.group_telegram_id = info.telegram_id
            result.group_username = info.username

        participant_data: dict[str, ParticipantSnapshot] = {}
        try:
            async for participant in gateway.iter_participants(group_ref):
                participant_id = str(participant.id)
                participant_data[participant_id] = ParticipantSnapshot(
                    telegram_id=participant_id,
                    first_name=participant.first_name,
                    last_name=participant.last_name,
                    username=participant.username,
                    is_bot_api=participant.bot,
                )
            result.participants_complete = True
        except FloodWaitError as exc:
            result.flood_waits += 1
            _record_collection_error(
                result,
                f"Telegram ограничил получение участников; повторите через {exc.seconds} с",
            )
            logger.warning(
                "Telegram rate limit during participant collection (%s seconds)",
                exc.seconds,
                extra={"event": "telegram.flood_wait"},
            )
        except (TimeoutError, RPCError, OSError, ValueError) as exc:
            _record_collection_error(
                result,
                f"Не удалось получить список участников ({type(exc).__name__})",
            )
            logger.error(
                "Telegram participant collection failed (%s)",
                type(exc).__name__,
                extra={"event": "telegram.error"},
            )

        result.participants = list(participant_data.values())
        if result.participants_complete and not participant_data:
            result.messages_complete = True
        elif participant_data:
            cutoff = datetime.now(UTC) - timedelta(days=config.observation_days)
            observations: dict[str, list[MessageObservation]] = defaultdict(list)
            try:
                async for message in gateway.iter_messages(
                    group_ref,
                    limit=config.max_messages,
                    cutoff=cutoff,
                ):
                    message_date = message.date
                    if message_date.tzinfo is None:
                        message_date = message_date.replace(tzinfo=UTC)
                    if message_date < cutoff:
                        continue
                    result.processed_messages += 1
                    sender_id = (
                        str(message.sender_id)
                        if message.sender_id is not None
                        else None
                    )
                    if sender_id in participant_data:
                        observations[sender_id].append(
                            MessageObservation(
                                text=message.message or "",
                                timestamp=message_date,
                            )
                        )
                result.messages_complete = True
            except FloodWaitError as exc:
                result.flood_waits += 1
                _record_collection_error(
                    result,
                    f"Telegram ограничил получение истории сообщений; "
                    f"повторите через {exc.seconds} с",
                )
                logger.warning(
                    "Telegram rate limit during message collection (%s seconds)",
                    exc.seconds,
                    extra={"event": "telegram.flood_wait"},
                )
            except (TimeoutError, RPCError, OSError, ValueError) as exc:
                _record_collection_error(
                    result,
                    f"Не удалось получить историю сообщений ({type(exc).__name__})",
                )
                logger.error(
                    "Telegram message collection failed (%s)",
                    type(exc).__name__,
                    extra={"event": "telegram.error"},
                )
            result.observations = dict(observations)
    except TelegramGatewayConfigurationError as exc:
        _record_collection_error(result, str(exc))
        logger.error(
            "Telegram gateway configuration failed (%s)",
            type(exc).__name__,
            extra={"event": "telegram.configuration_error"},
        )
    except FloodWaitError as exc:
        result.flood_waits += 1
        _record_collection_error(
            result,
            f"Telegram ограничил подключение; повторите через {exc.seconds} с",
        )
        logger.warning(
            "Telegram rate limit during connection (%s seconds)",
            exc.seconds,
            extra={"event": "telegram.flood_wait"},
        )
    except (TimeoutError, RPCError, OSError, ValueError, RuntimeError) as exc:
        _record_collection_error(
            result,
            f"Не удалось подключиться к Telegram ({type(exc).__name__})",
        )
        logger.error(
            "Telegram connection failed (%s)",
            type(exc).__name__,
            extra={"event": "telegram.error"},
        )
    finally:
        if gateway_started and gateway is not None:
            try:
                await gateway.stop()
            except Exception as exc:  # noqa: BLE001 - cleanup must not mask collection
                _record_collection_error(
                    result,
                    f"Ошибка отключения от Telegram ({type(exc).__name__})",
                )
                logger.error(
                    "Telegram client cleanup failed (%s)",
                    type(exc).__name__,
                    extra={"event": "telegram.cleanup_error"},
                )
    return result


def _record_collection_error(result: TelegramCollection, message: str) -> None:
    result.telegram_errors += 1
    if result.error_message:
        result.error_message = f"{result.error_message}; {message}"[:1000]
    else:
        result.error_message = message[:1000]
