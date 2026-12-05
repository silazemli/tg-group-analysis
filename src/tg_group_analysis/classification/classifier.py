from __future__ import annotations

from ..models import Category
from .config import ClassificationConfig
from .features import extract_features
from .models import ClassificationResult, MessageObservation


def classify_account(
    *,
    is_bot_api: bool | None,
    messages: list[MessageObservation],
    config: ClassificationConfig,
) -> ClassificationResult:
    observation_count = len(messages)
    if is_bot_api is True:
        return ClassificationResult(
            category=Category.bot,
            reasons=["Telegram API подтвердил официальный тип bot"],
            features={"official_bot": True, "observation_count": observation_count},
        )

    if is_bot_api is None:
        return ClassificationResult(
            category=Category.unknown,
            reasons=["Тип аккаунта недоступен через Telegram API"],
            features={"official_bot": None, "observation_count": observation_count},
        )

    if observation_count < config.minimum_messages:
        return ClassificationResult(
            category=Category.unknown,
            reasons=[
                (
                    f"Недостаточно наблюдений: получено {observation_count}, "
                    f"требуется минимум {config.minimum_messages}"
                )
            ],
            features={"official_bot": False, "observation_count": observation_count},
        )

    features = extract_features(messages, config)
    features["official_bot"] = False
    repetition_detected = bool(features["repetition_detected"])
    regularity_detected = bool(features["regularity_detected"])
    detected_count = int(repetition_detected) + int(regularity_detected)

    if detected_count == 2:
        return ClassificationResult(
            category=Category.userbot,
            reasons=[
                "Обнаружена высокая доля повторяющихся сообщений",
                "Обнаружена регулярность интервалов сообщений",
            ],
            features=features,
        )
    if detected_count == 1:
        detected_reason = (
            "Обнаружена высокая доля повторяющихся сообщений"
            if repetition_detected
            else "Обнаружена регулярность интервалов сообщений"
        )
        return ClassificationResult(
            category=Category.unknown,
            reasons=[
                "Обнаружен только один независимый признак автоматизации",
                detected_reason,
            ],
            features=features,
        )
    return ClassificationResult(
        category=Category.user,
        reasons=[
            "Достаточный объём наблюдений",
            "Высокая повторяемость и регулярность интервалов не обнаружены",
        ],
        features=features,
    )
