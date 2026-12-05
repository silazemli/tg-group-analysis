from __future__ import annotations

import time
from collections import Counter
from datetime import UTC, datetime

from sqlalchemy.orm import Session

from ..classification import ClassificationConfig, classify_account
from ..database import db_session
from ..logging_setup import configure_logging
from ..models import (
    AnalysisResult,
    Category,
    CollectionRun,
    Membership,
    RunStatus,
    TelegramAccount,
    TelegramGroup,
)
from .types import CollectionJob, TelegramCollection

logger = configure_logging()


def persist_collection(
    job: CollectionJob,
    collection: TelegramCollection,
    config: ClassificationConfig,
    started: float,
) -> None:
    with db_session() as db:
        run = db.get(CollectionRun, job.run_id)
        if run is None or run.status != RunStatus.running:
            return

        participants = collection.participants
        group = db.get(TelegramGroup, job.group_id)
        if group is not None and job.manual_account_id is None:
            _apply_group_metadata(db, group, collection)
        if job.manual_account_id is not None:
            _persist_manual_observation(db, job, collection, config)
            run.new_accounts = 0
            run.new_memberships = 0
            run.updated_accounts = int(bool(participants))
            run.new_records = 0
            run.updated_records = int(bool(participants))
            run.processed_messages = collection.processed_messages
            run.classifications = int(bool(participants))
            run.telegram_errors = collection.telegram_errors
            run.flood_waits = collection.flood_waits
            status = (
                RunStatus.completed
                if collection.telegram_errors == 0 and collection.messages_complete
                else RunStatus.partial
                if participants
                else RunStatus.failed
            )
            finish_run(db, run, status, collection.error_message, started)
            logger.info(
                "Manual observation finished: %s messages",
                collection.message_observation_count,
                extra={"event": "observation.finished", "task_id": job.run_id},
            )
            return
        telegram_ids = [participant.telegram_id for participant in participants]
        accounts = (
            db.query(TelegramAccount)
            .filter(TelegramAccount.telegram_id.in_(telegram_ids))
            .all()
            if telegram_ids
            else []
        )
        accounts_by_telegram_id = {account.telegram_id: account for account in accounts}

        new_accounts = 0
        updated_accounts = 0
        for participant in participants:
            account = accounts_by_telegram_id.get(participant.telegram_id)
            if account is None:
                account = TelegramAccount(
                    telegram_id=participant.telegram_id,
                    manual_source=False,
                )
                db.add(account)
                accounts_by_telegram_id[participant.telegram_id] = account
                new_accounts += 1
            else:
                updated_accounts += 1
            account.first_name = participant.first_name
            account.last_name = participant.last_name
            account.username = participant.username
            account.is_bot_api = participant.is_bot_api
            account.automatic_source = True
            account.active_observation = True
            account.unavailable_reason = None
        db.flush()

        account_ids = [account.id for account in accounts_by_telegram_id.values()]
        memberships = (
            db.query(Membership)
            .filter(
                Membership.group_id == job.group_id,
                Membership.account_id.in_(account_ids),
            )
            .all()
            if account_ids
            else []
        )
        memberships_by_account_id = {
            membership.account_id: membership for membership in memberships
        }
        analyses = (
            db.query(AnalysisResult)
            .filter(
                AnalysisResult.group_id == job.group_id,
                AnalysisResult.account_id.in_(account_ids),
            )
            .all()
            if account_ids
            else []
        )
        analyses_by_account_id = {
            analysis.account_id: analysis for analysis in analyses
        }

        new_memberships = 0
        category_counts: Counter[str] = Counter()
        for participant in participants:
            account = accounts_by_telegram_id[participant.telegram_id]
            if account.id not in memberships_by_account_id:
                membership = Membership(
                    account_id=account.id,
                    group_id=job.group_id,
                    automatic_source=True,
                    active_observation=True,
                )
                db.add(membership)
                memberships_by_account_id[account.id] = membership
                new_memberships += 1
            else:
                memberships_by_account_id[account.id].automatic_source = True
                memberships_by_account_id[account.id].active_observation = True

            analysis = analyses_by_account_id.get(account.id)
            is_new_analysis = analysis is None
            if analysis is None:
                analysis = AnalysisResult(
                    account_id=account.id,
                    group_id=job.group_id,
                )
                db.add(analysis)
                analyses_by_account_id[account.id] = analysis

            observations = collection.observations.get(participant.telegram_id, [])
            if collection.messages_complete or participant.is_bot_api is True:
                classification = classify_account(
                    is_bot_api=participant.is_bot_api,
                    messages=observations,
                    config=config,
                )
                analysis.category = classification.category
                analysis.reasons = classification.reasons
                analysis.observations = len(observations)
                analysis.behavioral_signals = classification.features
                analysis.official_bot = participant.is_bot_api
                analysis.analyzed_at = datetime.now(UTC)
                category_counts[classification.category.name] += 1
            elif is_new_analysis:
                category_counts[Category.unknown.name] += 1
                analysis.category = Category.unknown
                analysis.reasons = [
                    (
                        "История сообщений недоступна или получена не полностью; "
                        "результат классификации не подтверждён"
                    )
                ]
                analysis.observations = len(observations)
                analysis.behavioral_signals = {
                    "official_bot": participant.is_bot_api,
                    "observation_count": len(observations),
                    "message_history_complete": False,
                }
                analysis.official_bot = participant.is_bot_api
                analysis.analyzed_at = datetime.now(UTC)

        run.new_accounts = new_accounts
        run.new_memberships = new_memberships
        run.updated_accounts = updated_accounts
        run.new_records = new_accounts + new_memberships
        run.updated_records = updated_accounts
        run.processed_messages = collection.processed_messages
        run.classifications = sum(category_counts.values())
        run.telegram_errors = collection.telegram_errors
        run.flood_waits = collection.flood_waits

        if (
            collection.telegram_errors == 0
            and collection.participants_complete
            and collection.messages_complete
        ):
            status = RunStatus.completed
        elif participants or collection.processed_messages:
            status = RunStatus.partial
        else:
            status = RunStatus.failed
        error_message = (
            None
            if status == RunStatus.completed
            else collection.error_message or "Telegram collection returned no data"
        )
        finish_run(db, run, status, error_message, started)
        logger.info(
            "Classification finished: %s",
            dict(sorted(category_counts.items())),
            extra={"event": "classification.completed", "task_id": job.run_id},
        )
        logger.info(
            "Collection finished: %s participants, %s messages",
            len(participants),
            collection.processed_messages,
            extra={"event": "collection.finished", "task_id": job.run_id},
        )


def _persist_manual_observation(
    db: Session,
    job: CollectionJob,
    collection: TelegramCollection,
    config: ClassificationConfig,
) -> None:
    account = db.get(TelegramAccount, job.manual_account_id)
    if account is None:
        return
    participant = next(
        (item for item in collection.participants if item.telegram_id == account.telegram_id),
        None,
    )
    membership = (
        db.query(Membership)
        .filter_by(account_id=account.id, group_id=job.group_id)
        .first()
    )
    if membership is None:
        membership = Membership(
            account_id=account.id,
            group_id=job.group_id,
            manual_source=True,
            active_observation=True,
        )
        db.add(membership)
    else:
        membership.manual_source = True
        membership.active_observation = True
    if participant is not None:
        account.first_name = participant.first_name or account.first_name
        account.last_name = participant.last_name or account.last_name
        account.username = participant.username or account.username
        account.is_bot_api = participant.is_bot_api
        account.unavailable_reason = None
    elif collection.error_message:
        account.unavailable_reason = collection.error_message[:500]

    analysis = (
        db.query(AnalysisResult)
        .filter_by(account_id=account.id, group_id=job.group_id)
        .first()
    )
    is_new_analysis = analysis is None
    if analysis is None:
        analysis = AnalysisResult(account_id=account.id, group_id=job.group_id)
        db.add(analysis)
    messages = collection.observations.get(account.telegram_id, [])
    history_incomplete = participant is None or (
        not collection.messages_complete and participant.is_bot_api is not True
    )
    if history_incomplete and not is_new_analysis and analysis.observations > 0:
        return
    if history_incomplete:
        analysis.category = Category.unknown
        analysis.reasons = [
            collection.error_message or "История сообщений выбранной группы недоступна"
        ]
        analysis.observations = collection.message_observation_count
        analysis.behavioral_signals = {
            "official_bot": account.is_bot_api,
            "observation_count": collection.message_observation_count,
            "message_history_complete": collection.messages_complete,
        }
        analysis.official_bot = account.is_bot_api
    else:
        classification = classify_account(
            is_bot_api=participant.is_bot_api,
            messages=messages,
            config=config,
        )
        analysis.category = classification.category
        analysis.reasons = classification.reasons
        analysis.observations = len(messages)
        analysis.behavioral_signals = classification.features
        analysis.official_bot = participant.is_bot_api
    analysis.analyzed_at = datetime.now(UTC)


def _apply_group_metadata(
    db: Session, group: TelegramGroup, collection: TelegramCollection
) -> None:
    if collection.group_title:
        group.title = collection.group_title[:255]
    if collection.group_username:
        group.username = collection.group_username[:255].lower()
    if collection.group_telegram_id and group.telegram_id != collection.group_telegram_id:
        taken = (
            db.query(TelegramGroup.id)
            .filter(
                TelegramGroup.telegram_id == collection.group_telegram_id,
                TelegramGroup.id != group.id,
            )
            .first()
        )
        if taken is None:
            group.telegram_id = collection.group_telegram_id
    db.flush()


def finish_run(
    db: Session,
    run: CollectionRun,
    status: RunStatus,
    error_message: str | None,
    started: float,
) -> None:
    run.status = status
    run.finished_at = datetime.now(UTC)
    run.duration_seconds = time.monotonic() - started
    run.error_message = error_message
    group = db.get(TelegramGroup, run.group_id)
    if group and run.manual_account_id is None:
        group.last_run_status = status.value
        group.last_run_at = run.finished_at
    db.commit()
