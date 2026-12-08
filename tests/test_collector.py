import asyncio
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

from fakes import FakeTelegramGateway, PartialFakeTelegramGateway
from sqlalchemy import func

from tg_group_analysis.classification import (
    MessageObservation,
    load_config,
)
from tg_group_analysis.collector import (
    ParticipantSnapshot,
    TelegramCollection,
    _collect_telegram,
    _normalize_group_ref,
    coordinator,
    process_collection,
)
from tg_group_analysis.database import db_session
from tg_group_analysis.models import (
    AnalysisResult,
    Category,
    CollectionRun,
    Membership,
    RunStatus,
    TelegramAccount,
    TelegramGroup,
)


def test_group_reference_normalizes_numeric_id_and_username():
    assert _normalize_group_ref(None, 123456) == "123456"
    assert _normalize_group_ref("@public_group", None) == "public_group"


def test_partial_message_collection_marks_non_bots_unknown_and_splits_counters(
    monkeypatch,
):
    suffix = uuid4().hex
    known_id = f"known-{suffix}"
    new_id = f"new-{suffix}"
    config = load_config()
    with db_session() as db:
        group = TelegramGroup(title=f"Collector test {suffix}", telegram_id="123456")
        known_account = TelegramAccount(
            telegram_id=known_id,
            first_name="Known",
            is_bot_api=False,
            automatic_source=True,
        )
        db.add_all([group, known_account])
        db.flush()
        prior_analysis = AnalysisResult(
            account_id=known_account.id,
            group_id=group.id,
            category=Category.userbot,
            reasons=["previous successful analysis"],
            observations=80,
            behavioral_signals={"repetition_detected": True},
            official_bot=False,
        )
        run = CollectionRun(group_id=group.id, status=RunStatus.queued)
        db.add_all([prior_analysis, run])
        db.commit()
        run_id = run.id
        group_id = group.id
        known_account_id = known_account.id
        prior_analysis_id = prior_analysis.id

    collection = TelegramCollection(
        participants=[
            ParticipantSnapshot(known_id, "Known", None, None, False),
            ParticipantSnapshot(new_id, "New", None, None, None),
        ],
        observations={
            known_id: [
                MessageObservation("partial sample", datetime.now(UTC)),
            ]
        },
        participants_complete=True,
        messages_complete=False,
        processed_messages=1,
        telegram_errors=1,
        error_message="Не удалось получить историю сообщений (OSError)",
    )
    active_sessions = 0
    real_db_session = coordinator.db_session

    @contextmanager
    def tracked_db_session():
        nonlocal active_sessions
        with real_db_session() as db:
            active_sessions += 1
            try:
                yield db
            finally:
                active_sessions -= 1

    monkeypatch.setattr(coordinator, "db_session", tracked_db_session)
    collection_calls = []

    async def collect(group_ref, collection_config, _gateway_factory):
        assert active_sessions == 0
        collection_calls.append((group_ref, collection_config))
        return collection

    monkeypatch.setattr(coordinator, "_collect_telegram", collect)
    try:
        assert process_collection(run_id, config) is True
        assert process_collection(run_id, config) is False

        assert collection_calls == [("123456", config.collection)]
        with real_db_session() as db:
            run = db.get(CollectionRun, run_id)
            known_analysis = db.get(AnalysisResult, prior_analysis_id)
            new_account = db.query(TelegramAccount).filter_by(telegram_id=new_id).one()
            new_analysis = (
                db.query(AnalysisResult)
                .filter_by(account_id=new_account.id, group_id=group_id)
                .one()
            )
            assert run is not None
            assert run.status == RunStatus.partial
            assert run.new_accounts == 1
            assert run.new_memberships == 2
            assert run.updated_accounts == 1
            assert run.new_records == 3
            assert run.updated_records == 1
            assert known_analysis is not None
            assert known_analysis.category == Category.userbot
            assert known_analysis.reasons == ["previous successful analysis"]
            assert known_analysis.observations == 80
            assert new_account.is_bot_api is None
            assert new_analysis.category == Category.unknown
            assert "не полностью" in new_analysis.reasons[0]
    finally:
        with real_db_session() as db:
            group = db.get(TelegramGroup, group_id)
            known_account = db.get(TelegramAccount, known_account_id)
            new_account = (
                db.query(TelegramAccount).filter_by(telegram_id=new_id).first()
            )
            if group:
                db.delete(group)
            if known_account:
                db.delete(known_account)
            if new_account:
                db.delete(new_account)
            db.commit()


def test_partial_participant_fetch_keeps_data_and_stops_gateway():
    config = load_config()
    now = datetime.now(UTC)

    class FakeGateway:
        def __init__(self, _api_id, _api_hash, _session_path):
            self.client = self
            self.stopped = False

        async def start(self):
            pass

        async def is_user_authorized(self):
            return True

        async def iter_participants(self, _group_ref):
            yield SimpleNamespace(
                id=42,
                first_name="Partial",
                last_name=None,
                username=None,
                bot=None,
            )
            raise OSError("temporary network failure")

        async def iter_messages(self, _group_ref, limit, cutoff):
            assert limit == config.collection.max_messages
            assert (
                now
                - timedelta(days=config.collection.observation_days)
                - timedelta(seconds=1)
                < cutoff
                < now
            )
            yield SimpleNamespace(
                date=now,
                sender_id=42,
                message="sample",
            )

        async def stop(self):
            self.stopped = True

    gateway = FakeGateway(123, "test-hash", "/tmp/test.session")
    result = asyncio.run(
        _collect_telegram(
            "test-group",
            config.collection,
            gateway_factory=lambda: gateway,
        )
    )

    assert gateway.stopped
    assert result.participants_complete is False
    assert result.messages_complete is True
    assert result.telegram_errors == 1
    assert "список участников" in result.error_message
    assert len(result.participants) == 1
    assert result.participants[0].is_bot_api is None
    assert result.observations["42"][0].text == "sample"


def test_manual_observation_keeps_partial_messages_on_history_error(monkeypatch):
    from tg_group_analysis.collector.telegram import collect_observed_account

    config = load_config()
    monkeypatch.setenv("TG_API_ID", "123")
    monkeypatch.setenv("TG_API_HASH", "test-hash")
    now = datetime.now(UTC)

    class FakeObservedGateway:
        client = SimpleNamespace(is_user_authorized=lambda: None)

        async def start(self):
            pass

        async def stop(self):
            pass

        async def resolve_account(self, group_ref, telegram_id):
            assert group_ref == "target-group"
            assert telegram_id == "42"
            return SimpleNamespace(
                id=42,
                first_name="Observed",
                last_name=None,
                username=None,
                bot=False,
            )

        async def iter_messages(self, _group_ref, limit, cutoff):
            assert limit == config.collection.max_messages
            yield SimpleNamespace(sender_id=42, message="partial", date=now)
            raise OSError("temporary history error")

    gateway = FakeObservedGateway()

    async def is_user_authorized():
        return True

    gateway.client.is_user_authorized = is_user_authorized
    monkeypatch.setattr(
        "tg_group_analysis.collector.telegram.TelethonGateway",
        lambda *_args: gateway,
    )
    result = asyncio.run(
        collect_observed_account("target-group", "42", config.collection)
    )

    assert result.messages_complete is False
    assert result.observations["42"][0].text == "partial"
    assert result.message_observation_count == 1
    assert result.processed_messages == 1


def test_manual_observation_counts_flood_wait_during_account_resolution(monkeypatch):
    from telethon.errors import FloodWaitError

    from tg_group_analysis.collector.telegram import collect_observed_account

    config = load_config()

    class FakeObservedGateway:
        client = SimpleNamespace()

        async def start(self):
            pass

        async def stop(self):
            pass

        async def resolve_account(self, _group_ref, _telegram_id):
            raise FloodWaitError(None, capture=21)

    async def is_user_authorized():
        return True

    gateway = FakeObservedGateway()
    gateway.client.is_user_authorized = is_user_authorized
    monkeypatch.setattr(
        "tg_group_analysis.collector.telegram.TelethonGateway",
        lambda *_args: gateway,
    )
    monkeypatch.setenv("TG_API_ID", "123")
    monkeypatch.setenv("TG_API_HASH", "test-hash")

    result = asyncio.run(
        collect_observed_account("target-group", "42", config.collection)
    )

    assert result.flood_waits == 1
    assert result.telegram_errors == 1
    assert "21 с" in result.error_message


def test_gateway_is_not_stopped_if_start_fails():
    class FakeGateway:
        def __init__(self):
            self.stop_called = False

        async def start(self):
            raise RuntimeError("could not connect")

        async def stop(self):
            self.stop_called = True

        async def is_user_authorized(self):
            return True

    gateway = FakeGateway()
    result = asyncio.run(
        _collect_telegram(
            "test-group",
            load_config().collection,
            gateway_factory=lambda: gateway,
        )
    )

    assert gateway.stop_called is False
    assert result.telegram_errors == 1


def test_default_gateway_reports_missing_credentials(monkeypatch):
    monkeypatch.delenv("TG_API_ID", raising=False)
    monkeypatch.delenv("TG_API_HASH", raising=False)

    result = asyncio.run(_collect_telegram("test-group", load_config().collection))

    assert result.telegram_errors == 1
    assert result.error_message == "Telegram API credentials are not configured"


def test_resolve_account_finds_group_participant_without_cached_entity():
    from tg_group_analysis.telegram import TelethonGateway

    class FakeClient:
        async def iter_participants(self, group_ref):
            assert group_ref == "target-group"
            yield SimpleNamespace(id=7)
            yield SimpleNamespace(id=42)

    gateway = object.__new__(TelethonGateway)
    gateway.client = FakeClient()

    participant = asyncio.run(gateway.resolve_account("target-group", "42"))

    assert participant.id == 42


def test_numeric_group_refs_become_integers_for_telethon():
    from tg_group_analysis.telegram import to_peer

    assert to_peer("-1001234567890") == -1001234567890
    assert to_peer("mygroup") == "mygroup"


def test_group_metadata_is_applied_from_collection():
    from tg_group_analysis.collector.persistence import _apply_group_metadata

    suffix = uuid4().hex
    with db_session() as db:
        group = TelegramGroup(title="typed by admin", username=None)
        db.add(group)
        db.flush()
        _apply_group_metadata(
            db,
            group,
            TelegramCollection(
                group_title="Real Title",
                group_telegram_id=f"-100{int(suffix[:8], 16)}",
                group_username="RealName",
            ),
        )
        assert (group.title, group.username) == ("Real Title", "realname")
        assert group.telegram_id.startswith("-100")
        db.rollback()


def test_process_collection_uses_fake_gateway_and_preserves_unique_records(
    monkeypatch,
):
    monkeypatch.delenv("TG_API_ID", raising=False)
    monkeypatch.delenv("TG_API_HASH", raising=False)
    monkeypatch.delenv("TG_SESSION", raising=False)
    config = load_config()
    base_id = 1_000_000_000_000 + int(uuid4().hex[:12], 16)
    telegram_ids = [base_id + index for index in range(3)]
    telegram_id_strings = [str(telegram_id) for telegram_id in telegram_ids]
    partial_telegram_ids = [base_id + 10, base_id + 11, base_id + 12]
    all_telegram_id_strings = telegram_id_strings + [
        str(telegram_id) for telegram_id in partial_telegram_ids
    ]

    def fake_gateway_factory(gateway_type, participant_ids):
        return lambda: gateway_type(participant_ids=participant_ids)

    with db_session() as db:
        highest_related_group_id = max(
            db.query(func.max(TelegramGroup.id)).scalar() or 0,
            db.query(func.max(Membership.group_id)).scalar() or 0,
            db.query(func.max(AnalysisResult.group_id)).scalar() or 0,
        )
        group = TelegramGroup(
            id=highest_related_group_id + 1,
            title=f"Fake collection {uuid4().hex}",
            telegram_id=str(-base_id),
        )
        db.add(group)
        db.flush()
        group_id = group.id
        first_run = CollectionRun(group_id=group_id, status=RunStatus.queued)
        db.add(first_run)
        db.commit()
        first_run_id = first_run.id

    try:
        process_collection(
            first_run_id,
            config,
            gateway_factory=fake_gateway_factory(FakeTelegramGateway, telegram_ids),
        )

        with db_session() as db:
            first_run = db.get(CollectionRun, first_run_id)
            accounts = (
                db.query(TelegramAccount)
                .filter(TelegramAccount.telegram_id.in_(telegram_id_strings))
                .all()
            )
            memberships = db.query(Membership).filter_by(group_id=group_id).all()
            analyses = db.query(AnalysisResult).filter_by(group_id=group_id).all()
            assert first_run is not None
            assert first_run.status == RunStatus.completed
            assert len(accounts) == 3
            assert len(memberships) == 3
            assert len(analyses) == 3
            assert all(result.category == Category.unknown for result in analyses)
            duplicate_accounts = (
                db.query(TelegramAccount.telegram_id)
                .filter(TelegramAccount.telegram_id.in_(telegram_id_strings))
                .group_by(TelegramAccount.telegram_id)
                .having(func.count() > 1)
                .all()
            )
            duplicate_memberships = (
                db.query(Membership.account_id, Membership.group_id)
                .filter_by(group_id=group_id)
                .group_by(Membership.account_id, Membership.group_id)
                .having(func.count() > 1)
                .all()
            )
            duplicate_analyses = (
                db.query(AnalysisResult.account_id, AnalysisResult.group_id)
                .filter_by(group_id=group_id)
                .group_by(AnalysisResult.account_id, AnalysisResult.group_id)
                .having(func.count() > 1)
                .all()
            )
            assert not duplicate_accounts
            assert not duplicate_memberships
            assert not duplicate_analyses

            stopped_membership = memberships[0]
            stopped_membership.active_observation = False
            stopped_account_id = stopped_membership.account_id
            db.commit()
            second_run = CollectionRun(group_id=group_id, status=RunStatus.queued)
            db.add(second_run)
            db.commit()
            second_run_id = second_run.id

        process_collection(
            second_run_id,
            config,
            gateway_factory=fake_gateway_factory(FakeTelegramGateway, telegram_ids),
        )

        with db_session() as db:
            second_run = db.get(CollectionRun, second_run_id)
            accounts = (
                db.query(TelegramAccount)
                .filter(TelegramAccount.telegram_id.in_(telegram_id_strings))
                .all()
            )
            memberships = db.query(Membership).filter_by(group_id=group_id).all()
            analyses = db.query(AnalysisResult).filter_by(group_id=group_id).all()
            assert second_run is not None
            assert second_run.status == RunStatus.completed
            assert second_run.new_accounts == 0
            assert second_run.new_memberships == 0
            assert len(accounts) == len(memberships) == len(analyses) == 3
            stopped_membership = next(
                membership
                for membership in memberships
                if membership.account_id == stopped_account_id
            )
            assert stopped_membership.active_observation is False

            duplicate_accounts = (
                db.query(TelegramAccount.telegram_id)
                .filter(TelegramAccount.telegram_id.in_(telegram_id_strings))
                .group_by(TelegramAccount.telegram_id)
                .having(func.count() > 1)
                .all()
            )
            duplicate_memberships = (
                db.query(Membership.account_id, Membership.group_id)
                .filter_by(group_id=group_id)
                .group_by(Membership.account_id, Membership.group_id)
                .having(func.count() > 1)
                .all()
            )
            duplicate_analyses = (
                db.query(AnalysisResult.account_id, AnalysisResult.group_id)
                .filter_by(group_id=group_id)
                .group_by(AnalysisResult.account_id, AnalysisResult.group_id)
                .having(func.count() > 1)
                .all()
            )
            assert not duplicate_accounts
            assert not duplicate_memberships
            assert not duplicate_analyses

            partial_run = CollectionRun(group_id=group_id, status=RunStatus.queued)
            db.add(partial_run)
            db.commit()
            partial_run_id = partial_run.id

        process_collection(
            partial_run_id,
            config,
            gateway_factory=fake_gateway_factory(
                PartialFakeTelegramGateway, partial_telegram_ids
            ),
        )

        with db_session() as db:
            partial_run = db.get(CollectionRun, partial_run_id)
            accounts = (
                db.query(TelegramAccount)
                .filter(TelegramAccount.telegram_id.in_(all_telegram_id_strings))
                .all()
            )
            memberships = db.query(Membership).filter_by(group_id=group_id).all()
            analyses = db.query(AnalysisResult).filter_by(group_id=group_id).all()
            assert partial_run is not None
            assert partial_run.status == RunStatus.partial
            assert {account.telegram_id for account in accounts} == set(
                all_telegram_id_strings[:-1]
            )
            assert len(memberships) == len(analyses) == 5
    finally:
        with db_session() as db:
            db.query(AnalysisResult).filter_by(group_id=group_id).delete(
                synchronize_session=False
            )
            db.query(Membership).filter_by(group_id=group_id).delete(
                synchronize_session=False
            )
            group = db.get(TelegramGroup, group_id)
            if group is not None:
                db.delete(group)
            accounts = (
                db.query(TelegramAccount)
                .filter(TelegramAccount.telegram_id.in_(all_telegram_id_strings))
                .all()
            )
            for account in accounts:
                db.delete(account)
            db.commit()
