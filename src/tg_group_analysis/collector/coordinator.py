from __future__ import annotations

import asyncio
import time
from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from telethon.errors import RPCError

from ..classification import ClassificationConfig
from ..database import db_session
from ..logging_setup import configure_logging
from ..models import (
    CollectionRun,
    Membership,
    RunStatus,
    TelegramAccount,
    TelegramGroup,
)
from .persistence import finish_run, persist_collection
from .telegram import (
    GatewayFactory,
    TelethonGateway,
)
from .telegram import (
    collect_observed_account as _collect_observed_account,
)
from .telegram import (
    collect_telegram as _collect_telegram,
)
from .types import CollectionJob, ParticipantSnapshot, TelegramCollection

logger = configure_logging()


def process_collection(
    run_id: int,
    config: ClassificationConfig,
    gateway_factory: GatewayFactory = TelethonGateway.from_environment,
) -> bool:
    started = time.monotonic()
    job = _claim_collection_job(run_id, started)
    if job is None:
        return False

    try:
        if job.manual_account_id is not None:
            with db_session() as db:
                manual_run = db.get(CollectionRun, job.run_id)
                account_id = manual_run.manual_account_id if manual_run else None
                account = db.get(TelegramAccount, account_id) if account_id else None
                telegram_id = account.telegram_id if account else None
            if telegram_id is None:
                _fail_collection(
                    run_id,
                    RunStatus.failed,
                    "Observed account no longer exists",
                    started,
                )
                return True
            collection = asyncio.run(
                _collect_observed_account(job.group_ref, telegram_id, config.collection)
            )
        else:
            collection = asyncio.run(
                _collect_telegram(
                    job.group_ref,
                    config.collection,
                    gateway_factory,
                )
            )
    except (
        TimeoutError,
        RPCError,
        OSError,
        ValueError,
        TypeError,
        RuntimeError,
        SQLAlchemyError,
    ) as exc:
        logger.error(
            "Telegram collection failed (%s)",
            type(exc).__name__,
            extra={"event": "collection.error", "task_id": run_id},
        )
        _fail_collection(
            run_id,
            RunStatus.failed,
            f"Telegram connection failed ({type(exc).__name__})",
            started,
            telegram_error=isinstance(exc, (TimeoutError, RPCError, OSError)),
        )
        return True

    try:
        persist_collection(job, collection, config, started)
    except (SQLAlchemyError, OSError, ValueError, TypeError, RuntimeError) as exc:
        logger.error(
            "Could not save Telegram collection (%s)",
            type(exc).__name__,
            extra={"event": "collection.error", "task_id": run_id},
        )
        _fail_collection(
            run_id,
            RunStatus.failed,
            "Collection results could not be saved",
            started,
        )
    return True


def _claim_collection_job(run_id: int, started: float) -> CollectionJob | None:
    with db_session() as db:
        run = db.scalar(
            select(CollectionRun).where(CollectionRun.id == run_id).with_for_update()
        )
        if run is None:
            logger.error(
                "Collection run does not exist",
                extra={"event": "collection.error", "task_id": run_id},
            )
            return None
        if run.status != RunStatus.queued:
            return None

        group = db.get(TelegramGroup, run.group_id)
        if group is None:
            finish_run(db, run, RunStatus.failed, "Group no longer exists", started)
            return None

        if run.manual_account_id is not None:
            account = db.get(TelegramAccount, run.manual_account_id)
            membership = (
                db.query(Membership)
                .filter_by(account_id=run.manual_account_id, group_id=group.id)
                .first()
            )
            if (
                account is None
                or membership is None
                or not membership.active_observation
            ):
                finish_run(
                    db,
                    run,
                    RunStatus.failed,
                    "Observed account is inactive or unavailable",
                    started,
                )
                return None
            membership.manual_source = True
            group_ref = _normalize_group_ref(group.username, group.telegram_id)
        else:
            group_ref = _normalize_group_ref(group.username, group.telegram_id)
        if group_ref is None:
            finish_run(
                db,
                run,
                RunStatus.failed,
                "Group has no Telegram username or ID",
                started,
            )
            return None

        run.status = RunStatus.running
        run.attempt_count += 1
        run.started_at = datetime.now(UTC)
        run.error_message = None
        if run.manual_account_id is None:
            group.last_run_status = RunStatus.running.value
        db.commit()
        logger.info(
            "Collection started",
            extra={"event": "collection.started", "task_id": run_id},
        )
        return CollectionJob(
            run_id=run.id,
            group_id=group.id,
            group_ref=group_ref,
            manual_account_id=run.manual_account_id,
        )


def _normalize_group_ref(
    username: str | None, telegram_id: str | int | None
) -> str | None:
    group_ref = username or telegram_id
    return str(group_ref).lstrip("@") if group_ref is not None else None


def _fail_collection(
    run_id: int,
    status: RunStatus,
    error_message: str,
    started: float,
    *,
    telegram_error: bool = False,
) -> None:
    with db_session() as db:
        run = db.get(CollectionRun, run_id)
        if run is None or run.status != RunStatus.running:
            return
        if telegram_error:
            run.telegram_errors += 1
        finish_run(db, run, status, error_message, started)


__all__ = [
    "CollectionJob",
    "ParticipantSnapshot",
    "TelegramCollection",
    "_collect_telegram",
    "_normalize_group_ref",
    "process_collection",
]
