
from __future__ import annotations

import math
import random
from datetime import UTC, datetime, timedelta

from sqlalchemy.orm import Session

from .classification import (
    ClassificationConfig,
    MessageObservation,
    classify_account,
)
from .models import (
    AnalysisResult,
    GroupAccess,
    Membership,
    RunStatus,
    TelegramAccount,
    TelegramGroup,
    User,
    UserRole,
    CollectionRun,
)
from .security import hash_password


SPAM_MESSAGE = (
    "🔥 ЗАРАБОТОК ОТ 500$ В ДЕНЬ! "
    "Переходи по ссылке и получи бонус прямо сейчас!"
)

HUMAN_MESSAGES = [
    "Всем привет! Как дела?",
    "Кто-нибудь уже пробовал новую версию?",
    "Сегодня наконец разобрался с этой проблемой.",
    "Интересная идея, надо будет попробовать.",
    "Я немного по-другому это реализовал.",
    "Спасибо за помощь!",
    "Доброе утро всем!",
    "Есть вопрос по проекту.",
    "Согласен, выглядит неплохо.",
    "Кстати, кто-нибудь знает решение?",
    "Посмотрел, у меня всё работает.",
    "А можете объяснить, как это устроено?",
    "Вчера тоже столкнулся с такой проблемой.",
    "Отлично, теперь понятно.",
    "Кто-нибудь будет сегодня онлайн?",
]


def seed_demo(db: Session, config: ClassificationConfig) -> None:
    if db.query(User).filter_by(username="admin").first():
        return

    rng = random.Random(42)
    now = datetime.now(UTC)

    # USERS

    users = [
        User(
            username="admin",
            password_hash=hash_password("admin123"),
            role=UserRole.admin,
        ),
        User(
            username="alice",
            password_hash=hash_password("alice123"),
            role=UserRole.user,
        ),
        User(
            username="bob",
            password_hash=hash_password("bob123"),
            role=UserRole.user,
        ),
    ]

    db.add_all(users)
    db.flush()

    admin, alice, bob = users

    # GROUPS

    group_data = [
        ("Новости сообщества", "-1001000001", "community_news"),
        ("Python разработчики", "-1001000002", "python_developers"),
        ("Игровое сообщество", "-1001000003", "gaming_community"),
    ]

    groups = [
        TelegramGroup(
            title=title,
            telegram_id=telegram_id,
            username=username,
            created_at=now - timedelta(days=60 - index * 5),
        )
        for index, (title, telegram_id, username) in enumerate(group_data)
    ]

    db.add_all(groups)
    db.flush()

    # ACCESS

    access = [
        (alice, [0, 1]),
        (bob, [1, 2]),
    ]

    db.add_all(
        [
            GroupAccess(user_id=user.id, group_id=groups[index].id)
            for user, indexes in access
            for index in indexes
        ]
    )

    # ACCOUNT SCENARIOS

    scenarios = (
        ["human"] * 12
        + ["userbot"] * 5
        + ["repetition_only"] * 5
        + ["regularity_only"] * 5
        + ["official_bot"] * 6
        + ["api_unknown"] * 4
        + ["low_activity"] * 3
    )

    rng.shuffle(scenarios)

    first_names = [
        "Александр", "Мария", "Иван", "Анна", "Дмитрий",
        "Екатерина", "Максим", "Алиса", "Сергей", "Ольга",
        "Артём", "Виктория", "Михаил", "Елена", "Никита",
        "Полина", "Андрей", "Дарья", "Роман", "София",
    ]

    last_names = [
        "Иванов", "Петрова", "Сидоров", "Смирнова",
        "Кузнецов", "Попова", "Волков", "Соколова",
        "Морозов", "Новикова",
    ]

    accounts = []
    account_scenarios: dict[int, str] = {}

    for index, scenario in enumerate(scenarios):
        if scenario == "official_bot":
            first_name = f"Spam Bot {index}"
            is_bot_api = True
        elif scenario == "api_unknown":
            first_name = f"Unknown Account {index}"
            is_bot_api = None
        else:
            first_name = first_names[index % len(first_names)]
            is_bot_api = False

        account = TelegramAccount(
            telegram_id=str(100000 + index),
            first_name=first_name,
            last_name=last_names[index % len(last_names)],
            username=f"demo_{scenario}_{index + 1}",
            is_bot_api=is_bot_api,
            manual_source=index % 11 == 0,
            automatic_source=True,
            active_observation=True,
        )

        accounts.append(account)
        account_scenarios[index] = scenario

    db.add_all(accounts)
    db.flush()

    # MEMBERSHIPS

    account_groups: dict[int, list[TelegramGroup]] = {}

    for index, account in enumerate(accounts):
        primary_group = index % len(groups)
        group_indexes = {primary_group}

        extra_count = 1 if index == 0 else 0

        available = [i for i in range(len(groups)) if i != primary_group]
        if extra_count:
            group_indexes.update(rng.sample(available, extra_count))

        selected_groups = [
            groups[i] for i in sorted(group_indexes)
        ]

        account_groups[index] = selected_groups

        db.add_all(
            [
                Membership(
                    account_id=account.id,
                    group_id=group.id,
                    added_at=now - timedelta(days=rng.randint(1, 45)),
                    manual_source=account.manual_source,
                    automatic_source=account.automatic_source,
                )
                for group in selected_groups
            ]
        )

    db.flush()

    # CLASSIFICATION

    for index, account in enumerate(accounts):
        scenario = account_scenarios[index]

        for group in account_groups[index]:
            messages = _demo_messages(
                scenario=scenario,
                username=account.username or "",
                now=now - timedelta(hours=groups.index(group) * 3),
                config=config,
                rng=rng,
            )

            result = classify_account(
                is_bot_api=account.is_bot_api,
                messages=messages,
                config=config,
            )

            db.add(
                AnalysisResult(
                    account_id=account.id,
                    group_id=group.id,
                    category=result.category,
                    reasons=result.reasons,
                    observations=len(messages),
                    behavioral_signals=result.features,
                    official_bot=account.is_bot_api,
                    analyzed_at=now - timedelta(
                        minutes=rng.randint(0, 60 * 24 * 5)
                    ),
                )
            )

    # COLLECTION HISTORY

    for group_index, group in enumerate(groups):
        for run_index, days_ago in enumerate((30, 14, 1)):
            started_at = now - timedelta(days=days_ago)
            duration = rng.randint(30, 900)

            status = (
                RunStatus.failed
                if group_index == len(groups) - 1 and run_index == 1
                else RunStatus.partial
                if run_index == 1
                else RunStatus.completed
            )

            run = CollectionRun(
                group_id=group.id,
                status=status,
                started_at=started_at,
                finished_at=started_at + timedelta(seconds=duration),
                duration_seconds=duration,
                new_accounts=rng.randint(2, 15),
                new_memberships=rng.randint(3, 20),
                updated_accounts=rng.randint(5, 30),
                new_records=rng.randint(2, 15),
                updated_records=rng.randint(5, 30),
                processed_messages=rng.randint(100, 1500),
                classifications=rng.randint(10, 50),
                telegram_errors=(
                    rng.randint(1, 5)
                    if status != RunStatus.completed
                    else 0
                ),
                flood_waits=rng.randint(0, 2),
                error_message=(
                    "Telegram API временно недоступен"
                    if status == RunStatus.failed
                    else None
                ),
            )

            db.add(run)

            if run_index == 2:
                group.last_run_status = status.value
                group.last_run_at = run.finished_at

    db.commit()


def _demo_messages(
    *,
    scenario: str,
    username: str,
    now: datetime,
    config: ClassificationConfig,
    rng: random.Random,
) -> list[MessageObservation]:

    minimum = config.minimum_messages
    maximum = config.collection.max_messages

    if maximum < minimum:
        raise ValueError(
            "collection.max_messages must be >= minimum_messages"
        )

    if scenario == "api_unknown":
        return []

    if scenario == "official_bot":
        count = _message_count(config, repeated=True)
        return _build_messages(
            texts=[SPAM_MESSAGE] * count,
            intervals=[600] * (count - 1),
            now=now,
        )

    if scenario == "low_activity":
        count = max(0, minimum - 1)
        return _build_messages(
            texts=[
                f"{username}: редкое сообщение {i}"
                for i in range(count)
            ],
            intervals=[600] * max(0, count - 1),
            now=now,
        )

    if scenario == "userbot":
        count = _message_count(config, repeated=True)
        return _build_messages(
            texts=[SPAM_MESSAGE] * count,
            intervals=[300] * (count - 1),
            now=now,
        )

    if scenario == "repetition_only":
        count = _message_count(config, repeated=True)
        intervals = _irregular_intervals(
            count,
            config.regularity.max_coefficient_of_variation,
        )
        return _build_messages(
            texts=[SPAM_MESSAGE] * count,
            intervals=intervals,
            now=now,
        )

    if scenario == "regularity_only":
        count = _message_count(config, repeated=False)
        return _build_messages(
            texts=[
                f"{username}: {HUMAN_MESSAGES[i % len(HUMAN_MESSAGES)]} #{i}"
                for i in range(count)
            ],
            intervals=[300] * (count - 1),
            now=now,
        )

    # HUMAN

    count = _message_count(config, repeated=False)

    intervals = [
        rng.randint(60, 3600)
        for _ in range(count - 1)
    ]

    # Unique texts ensure no repetition signal.
    texts = [
        f"{username}: {HUMAN_MESSAGES[i % len(HUMAN_MESSAGES)]} #{i}"
        for i in range(count)
    ]

    return _build_messages(
        texts=texts,
        intervals=intervals,
        now=now,
    )


def _message_count(
    config: ClassificationConfig,
    *,
    repeated: bool,
) -> int:
    count = max(config.minimum_messages, 30)

    if repeated:
        threshold = config.repetition.threshold

        if threshold >= 1:
            raise ValueError(
                "repetition.threshold must be < 1 "
                "to detect repeated messages"
            )

        required = math.ceil(1 / (1 - threshold))
        count = max(count, required)

    if count > config.collection.max_messages:
        raise ValueError(
            "collection.max_messages is too small for demo scenarios. "
            f"Required: {count}, configured: "
            f"{config.collection.max_messages}"
        )

    return count


def _irregular_intervals(
    message_count: int,
    threshold: float,
) -> list[float]:
    intervals = [60.0] * (message_count - 1)

    if len(intervals) < 2:
        raise ValueError("Not enough messages to calculate regularity")

    for exponent in range(1, 15):
        intervals[-1] = 60.0 * (10 ** exponent)

        mean = sum(intervals) / len(intervals)
        variance = sum(
            (value - mean) ** 2 for value in intervals
        ) / len(intervals)

        coefficient = math.sqrt(variance) / mean

        if coefficient > threshold:
            return intervals

    raise ValueError(
        "Cannot generate sufficiently irregular intervals "
        "with the current message limit and regularity threshold"
    )


def _build_messages(
    *,
    texts: list[str],
    intervals: list[float],
    now: datetime,
) -> list[MessageObservation]:
    timestamps = [now]

    for interval in intervals:
        timestamps.append(
            timestamps[-1] - timedelta(seconds=interval)
        )

    return [
        MessageObservation(
            text=text,
            timestamp=timestamp,
        )
        for text, timestamp in zip(texts, timestamps)
    ]
