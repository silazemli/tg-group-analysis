import random
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError
from sqlalchemy.exc import SQLAlchemyError

from tg_group_analysis.app import create_app, parse_telegram_ref
from tg_group_analysis.classification import (
    MessageObservation,
    classify_account,
    load_config,
)
from tg_group_analysis.classification.features import calculate_repetition_ratio
from tg_group_analysis.database import database_available, db_session
from tg_group_analysis.demo import _demo_messages, seed_demo
from tg_group_analysis.models import (
    AnalysisResult,
    Category,
    CollectionRun,
    GroupAccess,
    Membership,
    RunStatus,
    TelegramAccount,
    TelegramGroup,
    User,
)
from tg_group_analysis.redis_queue import RedisQueue


@pytest.fixture
def client():
    app = create_app()
    with TestClient(app) as test_client:
        yield test_client


def login(client: TestClient, username: str, password: str):
    response = client.post(
        "/login",
        data={"username": username, "password": password},
        follow_redirects=False,
    )
    assert response.status_code == 303


def test_classification_rules():
    config = load_config()
    now = datetime.now(UTC)
    observation = MessageObservation("hello", now)
    bot_result = classify_account(
        is_bot_api=True,
        messages=[observation],
        config=config,
    )
    assert bot_result.category == Category.bot
    assert bot_result.features["official_bot"] is True

    insufficient = classify_account(
        is_bot_api=False,
        messages=[observation],
        config=config,
    )
    assert insufficient.category == Category.unknown
    assert "Недостаточно наблюдений" in insufficient.reasons[0]

    userbot_messages = _make_messages(
        ["automated status"] * config.minimum_messages,
        [300],
        now,
    )
    userbot = classify_account(
        is_bot_api=False,
        messages=userbot_messages,
        config=config,
    )
    assert userbot.category == Category.userbot
    assert userbot.features["repetition_detected"] is True
    assert userbot.features["regularity_detected"] is True

    one_signal_messages = _make_messages(
        ["repeated"] * config.minimum_messages,
        [60, 600, 90, 900, 180, 1200],
        now,
    )
    one_signal = classify_account(
        is_bot_api=False,
        messages=one_signal_messages,
        config=config,
    )
    assert one_signal.category == Category.unknown
    assert one_signal.features["repetition_detected"] is True
    assert one_signal.features["regularity_detected"] is False

    regular_unique_messages = _make_messages(
        [f"unique message {index}" for index in range(config.minimum_messages)],
        [300],
        now,
    )
    one_regular_signal = classify_account(
        is_bot_api=False,
        messages=regular_unique_messages,
        config=config,
    )
    assert one_regular_signal.category == Category.unknown
    assert one_regular_signal.features["repetition_detected"] is False
    assert one_regular_signal.features["regularity_detected"] is True

    human_messages = _make_messages(
        [f"message {index}" for index in range(config.minimum_messages)],
        [180, 240, 300, 660, 420],
        now,
    )
    human = classify_account(
        is_bot_api=False,
        messages=human_messages,
        config=config,
    )
    assert human.category == Category.user
    assert human.features["repetition_detected"] is False
    assert human.features["regularity_detected"] is False

    unavailable = classify_account(
        is_bot_api=None,
        messages=userbot_messages,
        config=config,
    )
    assert unavailable.category == Category.unknown


def test_seed_demo_matches_acceptance_fixture():
    from sqlalchemy import create_engine, func
    from sqlalchemy.orm import sessionmaker

    from tg_group_analysis.models import Base

    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    session_factory = sessionmaker(bind=engine)
    with session_factory() as db:
        seed_demo(db, load_config())
        assert db.query(User).count() == 3
        assert db.query(TelegramGroup).count() == 3
        assert db.query(GroupAccess).count() == 4
        failed_runs = db.query(CollectionRun).filter_by(status=RunStatus.failed).all()
        assert len(failed_runs) == 1
        last_group = db.query(TelegramGroup).order_by(TelegramGroup.id.desc()).first()
        assert last_group is not None
        assert failed_runs[0].group_id == last_group.id
        sourced_memberships = (
            db.query(Membership, TelegramAccount)
            .join(TelegramAccount, Membership.account_id == TelegramAccount.id)
            .all()
        )
        assert all(
            membership.manual_source == account.manual_source
            and membership.automatic_source == account.automatic_source
            for membership, account in sourced_memberships
        )
        multi_group_account = (
            db.query(Membership.account_id)
            .group_by(Membership.account_id)
            .having(func.count(Membership.group_id) > 1)
            .first()
        )
        assert multi_group_account is not None
        assert db.query(AnalysisResult.category).distinct().count() == 4
    engine.dispose()


def _make_messages(
    texts: list[str], intervals: list[int], now: datetime
) -> list[MessageObservation]:
    elapsed_seconds = 0
    messages = []
    for index, text in enumerate(texts):
        if index:
            elapsed_seconds += intervals[(index - 1) % len(intervals)]
        messages.append(
            MessageObservation(
                text=text,
                timestamp=now - timedelta(seconds=elapsed_seconds),
            )
        )
    return messages


def test_repetition_normalizes_case_and_whitespace():
    messages = [
        MessageObservation(" Hello   there ", datetime.now(UTC)),
        MessageObservation("hello there", datetime.now(UTC)),
        MessageObservation("Different", datetime.now(UTC)),
    ]
    assert calculate_repetition_ratio(messages) == pytest.approx(1 / 3)


def test_classification_config_rejects_invalid_threshold(tmp_path: Path):
    invalid_config = tmp_path / "classification.yaml"
    invalid_config.write_text(
        "minimum_messages: 20\n"
        "repetition:\n"
        "  threshold: 1.5\n"
        "regularity:\n"
        "  max_coefficient_of_variation: 0.18\n"
        "collection:\n"
        "  max_messages: 500\n"
        "  observation_days: 7\n",
        encoding="utf-8",
    )
    with pytest.raises(ValidationError):
        load_config(invalid_config)


def test_demo_fixtures_match_all_categories():
    config = load_config()
    now = datetime.now(UTC)
    scenarios = {
        "human": (Category.user, False),
        "official_bot": (Category.bot, True),
        "userbot": (Category.userbot, False),
        "api_unknown": (Category.unknown, None),
    }
    for index, (scenario, (category, is_bot)) in enumerate(scenarios.items()):
        result = classify_account(
            is_bot_api=is_bot,
            messages=_demo_messages(
                scenario=scenario,
                username=f"test_{scenario}",
                now=now,
                config=config,
                rng=random.Random(index),
            ),
            config=config,
        )
        assert result.category == category


def test_login_and_group_access(client: TestClient):
    with db_session() as db:
        alice = db.query(User).filter_by(username="alice").one()
        assigned_group_ids = {
            group_id
            for (group_id,) in db.query(GroupAccess.group_id)
            .filter(GroupAccess.user_id == alice.id)
            .all()
        }
        inaccessible_group = next(
            group
            for group in db.query(TelegramGroup).all()
            if group.id not in assigned_group_ids
        )

    login(client, "alice", "alice123")
    response = client.get("/participants")
    assert response.status_code == 200
    assert "demo_" in response.text

    response = client.get(f"/groups/{inaccessible_group.id}")
    assert response.status_code == 404


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("-1001234567890", ("-1001234567890", None)),
        ("123456789", ("123456789", None)),
        ("@mygroup", (None, "mygroup")),
        ("https://t.me/mygroup/", (None, "mygroup")),
        ("t.me/MyGroup?start=1", (None, "mygroup")),
        ("https://t.me/c/1234567890/55", ("-1001234567890", None)),
    ],
)
def test_parse_telegram_ref(value, expected):
    assert parse_telegram_ref(value) == expected


@pytest.mark.parametrize("value", ["https://t.me/+AbCdEf123", "bad name!", "https://t.me/joinchat/xyz"])
def test_parse_telegram_ref_rejects_unsupported_links(value):
    with pytest.raises(ValueError):
        parse_telegram_ref(value)


def test_parse_telegram_ref_rejects_empty_value():
    with pytest.raises(ValueError):
        parse_telegram_ref(" https://t.me/ ")


def test_admin_add_group_normalizes_ids_and_usernames(client: TestClient):
    login(client, "admin", "admin123")
    suffix = uuid4().hex[:10]
    telegram_id = f"-100{int(suffix, 16)}"
    group_ids = []
    try:
        numeric_response = client.post(
            "/admin/groups",
            data={
                "title": f"Numeric group {suffix}",
                "telegram_ref": telegram_id,
            },
            follow_redirects=False,
        )
        username = f"group_{suffix}"
        username_response = client.post(
            "/admin/groups",
            data={
                "title": f"Username group {suffix}",
                "telegram_ref": f"https://t.me/@{username}/",
            },
            follow_redirects=False,
        )
        invalid_response = client.post(
            "/admin/groups",
            data={
                "title": f"Invalid group {suffix}",
                "telegram_ref": "https://t.me/",
            },
            follow_redirects=False,
        )
        assert numeric_response.status_code == 303
        assert username_response.status_code == 303
        assert invalid_response.status_code == 400
        with db_session() as db:
            numeric_group = (
                db.query(TelegramGroup).filter_by(telegram_id=telegram_id).one()
            )
            username_group = db.query(TelegramGroup).filter_by(username=username).one()
            group_ids.extend([numeric_group.id, username_group.id])
            assert numeric_group.username is None
            assert username_group.telegram_id is None
    finally:
        with db_session() as db:
            for group_id in group_ids:
                group = db.get(TelegramGroup, group_id)
                if group:
                    db.delete(group)
            db.commit()


def test_grafana_proxy_requires_authenticated_site_admin(client: TestClient):
    assert client.get("/grafana/").status_code == 401

    login(client, "alice", "alice123")
    assert client.get("/grafana/").status_code == 403

    client.post("/logout", follow_redirects=False)
    login(client, "admin", "admin123")
    with patch("httpx.AsyncClient.request") as request:
        request.return_value.status_code = 200
        request.return_value.content = b"grafana"
        request.return_value.headers = {"content-type": "text/html"}
        response = client.get("/grafana/api/health")

    assert response.status_code == 200
    assert response.content == b"grafana"
    request.assert_called_once()


def test_admin_can_create_user(client: TestClient):
    with db_session() as db:
        existing = db.query(User).filter_by(username="charlie-test").first()
        if existing:
            db.delete(existing)
            db.commit()
    login(client, "admin", "admin123")
    response = client.post(
        "/admin/users",
        data={
            "username": "charlie-test",
            "password": "charlie123",
            "role": "user",
        },
        follow_redirects=False,
    )
    assert response.status_code == 303


@pytest.mark.parametrize("password", ["x" * 1025, "я" * 513])
def test_admin_rejects_invalid_password_length(client: TestClient, password: str):
    login(client, "admin", "admin123")
    username = f"invalid-password-{uuid4().hex}"

    response = client.post(
        "/admin/users",
        data={"username": username, "password": password, "role": "user"},
        follow_redirects=False,
    )

    assert response.status_code == 400
    assert response.json()["detail"] == "Пароль должен содержать от 1 до 1024 байт UTF-8"
    with db_session() as db:
        assert db.query(User).filter_by(username=username).first() is None


def test_admin_can_enqueue_collection(client: TestClient):
    login(client, "admin", "admin123")

    def enqueue_and_complete(run_id):
        with db_session() as db:
            run = db.get(CollectionRun, run_id)
            assert run is not None
            run.status = RunStatus.completed
            group = db.get(TelegramGroup, run.group_id)
            assert group is not None
            group.last_run_status = RunStatus.completed.value
            db.commit()

    with patch(
        "tg_group_analysis.redis_queue.RedisQueue.enqueue",
        side_effect=enqueue_and_complete,
    ) as enqueue:
        response = client.post(
            "/admin/groups/1/collect",
            follow_redirects=False,
        )
    assert response.status_code == 303
    enqueue.assert_called_once()
    run_id = enqueue.call_args.args[0]
    with db_session() as db:
        run = db.get(CollectionRun, run_id)
        assert run is not None
        group = db.get(TelegramGroup, run.group_id)
        assert run.status == RunStatus.completed
        assert group is not None
        assert group.last_run_status == RunStatus.completed.value


def test_group_detail_shows_collection_counts_and_limitations(client: TestClient):
    with db_session() as db:
        run = CollectionRun(
            group_id=1,
            status=RunStatus.partial,
            classifications=7,
            processed_messages=42,
            telegram_errors=1,
            flood_waits=1,
            error_message="Telegram ограничил получение истории сообщений; "
            "повторите через 30 с",
        )
        db.add(run)
        db.commit()
        run_id = run.id

    try:
        login(client, "admin", "admin123")
        response = client.get("/groups/1")
        assert response.status_code == 200
        assert "Получено участников: 7" in response.text
        assert "обработано сообщений: 42" in response.text
        assert "Ошибок Telegram: 1" in response.text
        assert "Ограничений частоты Telegram: 1" in response.text
        assert "повторите через 30 с" in response.text
    finally:
        with db_session() as db:
            run = db.get(CollectionRun, run_id)
            if run:
                db.delete(run)
                db.commit()


def test_non_admin_cannot_enqueue_collection(client: TestClient):
    login(client, "alice", "alice123")
    response = client.post("/admin/groups/1/collect")
    assert response.status_code == 403


def test_group_access_filters_and_revoke_take_effect_next_request(
    client: TestClient,
):
    suffix = uuid4().hex[:10]
    group_title = f"Private test group {suffix}"
    marker = f"private-marker-{suffix}"
    with db_session() as db:
        alice = db.query(User).filter_by(username="alice").one()
        group = TelegramGroup(title=group_title, username=f"private_{suffix}")
        account = TelegramAccount(
            telegram_id=f"private-{suffix}",
            first_name=marker,
            automatic_source=True,
        )
        db.add_all([group, account])
        db.flush()
        group_id = group.id
        account_id = account.id
        db.add_all(
            [
                GroupAccess(user_id=alice.id, group_id=group.id),
                Membership(account_id=account.id, group_id=group.id),
                AnalysisResult(
                    account_id=account.id,
                    group_id=group.id,
                    category=Category.user,
                    reasons=["test data"],
                    observations=20,
                ),
            ]
        )
        db.commit()

    try:
        login(client, "alice", "alice123")
        response = client.get(f"/participants?groups={group_id}")
        assert group_title in response.text
        assert marker in response.text
        assert client.get("/participants?groups=999999").status_code == 404

        login(client, "bob", "bob123")
        response = client.get("/groups")
        assert group_title not in response.text
        response = client.get(f"/participants?groups={group_id}&search={marker}")
        assert response.status_code == 404

        login(client, "admin", "admin123")
        response = client.get(f"/groups/{group_id}")
        assert "Отозвать доступ" in response.text
        assert "alice" in response.text
        response = client.post(
            f"/admin/groups/{group_id}/access/{alice.id}/revoke",
            follow_redirects=False,
        )
        assert response.status_code == 303
        assert response.headers["location"] == f"/groups/{group_id}"

        login(client, "alice", "alice123")
        assert client.get(f"/groups/{group_id}").status_code == 404
        response = client.get(f"/participants?groups={group_id}&search={marker}")
        assert response.status_code == 404
    finally:
        with db_session() as db:
            group = db.get(TelegramGroup, group_id)
            account = db.get(TelegramAccount, account_id)
            if group:
                db.delete(group)
            if account:
                db.delete(account)
            db.commit()


def test_redis_queue_streams_and_acknowledges_run_ids():
    queue = RedisQueue()
    message_id = "1-0"
    with (
        patch.object(queue.client, "xgroup_create"),
        patch.object(queue.client, "xadd", return_value=message_id) as enqueue,
        patch.object(queue.client, "xautoclaim", return_value=("0-0", [], [])),
        patch.object(
            queue.client,
            "xreadgroup",
            return_value=[("collection:stream", [(message_id, {"run_id": "42"})])],
        ),
        patch.object(queue.client, "xack", return_value=1) as acknowledge,
        patch.object(queue.client, "xdel", return_value=1) as delete,
    ):
        queue.enqueue(42)
        message = queue.dequeue(timeout=1)
        assert message is not None
        assert message.run_id == 42
        assert message.message_id == message_id
        queue.acknowledge(message)

    enqueue.assert_called_once_with("collection:stream", {"run_id": "42"})
    acknowledge.assert_called_once_with("collection:stream", "collection:workers", message_id)
    delete.assert_called_once_with("collection:stream", message_id)


def test_metrics_exports_business_and_database_metrics(client: TestClient, monkeypatch):
    token = "unit-test-metrics-token"
    monkeypatch.setenv("METRICS_TOKEN", token)
    response = client.get("/metrics", headers={"Authorization": f"Bearer {token}"})
    assert response.status_code == 200
    for metric in (
        "database_up",
        "telegram_groups_total",
        "telegram_group_memberships",
        "telegram_accounts_by_category",
        "telegram_manual_accounts",
        "collection_runs_total",
        "collection_processed_messages_total",
        "telegram_api_errors_total",
    ):
        assert metric in response.text


def test_metrics_endpoint_requires_bearer_token(client: TestClient, monkeypatch):
    token = "unit-test-metrics-token"
    monkeypatch.setenv("METRICS_TOKEN", token)

    assert client.get("/metrics").status_code == 401
    assert (
        client.get(
            "/metrics", headers={"Authorization": "Bearer wrong-token"}
        ).status_code
        == 401
    )
    response = client.get("/metrics", headers={"Authorization": f"Bearer {token}"})
    assert response.status_code == 200
    assert "telegram_accounts_total" in response.text


def test_metrics_use_route_templates(client: TestClient, monkeypatch):
    token = "unit-test-metrics-token"
    monkeypatch.setenv("METRICS_TOKEN", token)
    login(client, "admin", "admin123")

    response = client.get("/groups/1")
    assert response.status_code == 200
    metrics = client.get("/metrics", headers={"Authorization": f"Bearer {token}"}).text
    assert 'path="/groups/{group_id}"' in metrics
    assert 'path="/groups/1"' not in metrics


def test_login_rejects_inactive_users(client: TestClient):
    with db_session() as db:
        alice = db.query(User).filter_by(username="alice").one()
        alice.is_active = False
        db.commit()
    try:
        response = client.post(
            "/login",
            data={"username": "alice", "password": "alice123"},
            follow_redirects=False,
        )
        assert response.status_code == 401
    finally:
        with db_session() as db:
            alice = db.query(User).filter_by(username="alice").one()
            alice.is_active = True
            db.commit()


def test_index_redirects_inactive_user_to_login(client: TestClient):
    login(client, "alice", "alice123")
    with db_session() as db:
        alice = db.query(User).filter_by(username="alice").one()
        alice.is_active = False
        db.commit()
    try:
        response = client.get("/", follow_redirects=False)
        assert response.status_code == 303
        assert response.headers["location"] == "/login"
    finally:
        with db_session() as db:
            alice = db.query(User).filter_by(username="alice").one()
            alice.is_active = True
            db.commit()


def test_login_cookie_security_attributes(client: TestClient, monkeypatch):
    monkeypatch.setattr("tg_group_analysis.app.main.COOKIE_SECURE", True)
    response = client.post(
        "/login",
        data={"username": "admin", "password": "admin123"},
        follow_redirects=False,
    )
    cookie = response.headers["set-cookie"].lower()
    assert "httponly" in cookie
    assert "secure" in cookie
    assert "samesite=lax" in cookie
    assert "max-age=43200" in cookie


def test_demo_seed_only_runs_when_demo_mode_enabled(monkeypatch):
    monkeypatch.setenv("DEMO_MODE", "false")
    with (
        patch("tg_group_analysis.app.main.seed_demo") as seed_demo,
        TestClient(create_app()),
    ):
        seed_demo.assert_not_called()


def test_demo_migration_preserves_existing_data(monkeypatch):
    from sqlalchemy import create_engine, text

    from tg_group_analysis import migrate

    engine = create_engine("sqlite://")
    monkeypatch.setattr(migrate, "engine", engine, raising=False)
    monkeypatch.setattr(migrate.command, "upgrade", lambda *_args: None)
    monkeypatch.setenv("DEMO_MODE", "true")
    try:
        with engine.begin() as connection:
            connection.execute(text("CREATE TABLE site_users (username TEXT)"))
            connection.execute(
                text("INSERT INTO site_users (username) VALUES ('keep me')")
            )

        migrate.main()

        with engine.connect() as connection:
            username = connection.execute(
                text("SELECT username FROM site_users")
            ).scalar_one()
        assert username == "keep me"
    finally:
        engine.dispose()


def test_participants_page_is_bounded(client: TestClient):
    login(client, "alice", "alice123")
    assert client.get("/participants?page=10001").status_code == 422


def test_manual_account_id_validation_and_existing_account_update(
    client: TestClient,
):
    login(client, "admin", "admin123")
    assert (
        client.post(
            "/admin/accounts",
            data={
                "telegram_id": "not-a-telegram-id",
                "group_id": 1,
            },
        ).status_code
        == 400
    )

    telegram_id = str(9_000_000_000_000 + int(uuid4().hex[:8], 16))
    with db_session() as db:
        account = TelegramAccount(
            telegram_id=telegram_id,
            first_name="Old name",
            username="old_name",
        )
        db.add(account)
        db.commit()
        account_id = account.id
    try:
        response = client.post(
            "/admin/accounts",
            data={
                "telegram_id": telegram_id,
                "first_name": "Updated name",
                "username": "@updated_name",
                "group_id": 1,
            },
            follow_redirects=False,
        )
        assert response.status_code == 303
        with db_session() as db:
            account = db.get(TelegramAccount, account_id)
            assert account is not None
            assert account.first_name == "Updated name"
            assert account.username == "updated_name"
    finally:
        with db_session() as db:
            account = db.get(TelegramAccount, account_id)
            if account:
                db.delete(account)
                db.commit()


def test_required_audit_events_are_structured(caplog):
    import logging

    caplog.set_level(logging.INFO, logger="tg-group-analysis")
    with TestClient(create_app()) as client:
        with db_session() as db:
            alice = db.query(User).filter_by(username="alice").one()
            group_id = db.query(TelegramGroup.id).first()[0]
            user_id = alice.id
            assignment = db.query(GroupAccess).filter_by(
                user_id=user_id, group_id=group_id
            ).first()
            if assignment:
                db.delete(assignment)
                db.commit()
        client.post("/login", data={"username": "missing", "password": "bad"})
        response = client.post(
            "/login", data={"username": "admin", "password": "admin123"},
            follow_redirects=False,
        )
        assert response.status_code == 303
        client.post(
            f"/admin/groups/{group_id}/access",
            data={"user_id": user_id},
            follow_redirects=False,
        )
        client.post(
            f"/admin/groups/{group_id}/access/{user_id}/revoke",
            follow_redirects=False,
        )
    events = {record.event for record in caplog.records if hasattr(record, "event")}
    assert {
        "auth.login_failed",
        "auth.login_succeeded",
        "access.granted",
        "access.revoked",
        "application.started",
        "application.stopped",
    } <= events


def test_health_returns_503_when_database_is_unavailable(client: TestClient):
    with (
        patch("tg_group_analysis.app.main.database_available", return_value=False),
        patch("tg_group_analysis.app.main.RedisQueue.ping") as redis_check,
    ):
        response = client.get("/health")
    assert response.status_code == 503
    assert response.json() == {"detail": "Database unavailable"}
    redis_check.assert_not_called()


def test_liveness_does_not_depend_on_database_or_redis(client: TestClient):
    with (
        patch("tg_group_analysis.app.main.database_available", return_value=False),
        patch("tg_group_analysis.app.main.RedisQueue.ping", side_effect=RuntimeError),
    ):
        response = client.get("/health/live")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_database_available_returns_false_for_connection_error():
    with patch(
        "tg_group_analysis.database.engine.connect",
        side_effect=SQLAlchemyError("database unavailable"),
    ):
        assert database_available() is False


def test_db_session_rolls_back_on_exception():
    username = f"rollback-{uuid4().hex}"
    with pytest.raises(RuntimeError, match="abort transaction"), db_session() as db:
        db.add(User(username=username, password_hash="unused"))
        raise RuntimeError("abort transaction")

    with db_session() as db:
        assert db.query(User).filter_by(username=username).first() is None


def test_health_checks_database_and_redis(client: TestClient):
    with (
        patch("tg_group_analysis.app.main.database_available") as database_check,
        patch("tg_group_analysis.app.main.RedisQueue.ping") as redis_check,
    ):
        response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "database": "ok", "redis": "ok"}
    database_check.assert_called_once()
    redis_check.assert_called_once()

def test_cross_origin_write_is_rejected(client: TestClient):
    login(client, "admin", "admin123")
    response = client.post(
        "/admin/groups",
        data={"title": "x", "telegram_ref": "@crossorigin"},
        headers={"origin": "https://evil.example"},
    )
    assert response.status_code == 403


def test_participants_page_shows_source_and_no_cache(client: TestClient):
    login(client, "admin", "admin123")
    response = client.get("/participants")
    assert "Источник" in response.text
    assert response.headers["cache-control"] == "no-store"