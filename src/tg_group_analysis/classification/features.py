from __future__ import annotations

from collections import Counter
from itertools import pairwise

from .config import ClassificationConfig
from .models import FeatureValue, MessageObservation


def calculate_repetition_ratio(messages: list[MessageObservation]) -> float:
    texts = [
        " ".join(message.text.casefold().split())
        for message in messages
        if message.text.strip()
    ]
    if not texts:
        return 0.0
    counts = Counter(texts)
    repeated = sum(count - 1 for count in counts.values())
    return repeated / len(texts)


def calculate_intervals(messages: list[MessageObservation]) -> list[float]:
    timestamps = sorted(message.timestamp for message in messages)
    return [
        (later - earlier).total_seconds()
        for earlier, later in pairwise(timestamps)
        if (later - earlier).total_seconds() > 0
    ]


def calculate_interval_statistics(
    intervals: list[float],
) -> tuple[float | None, float | None]:
    if len(intervals) < 2:
        return None, None
    mean = sum(intervals) / len(intervals)
    if mean == 0:
        return None, None
    variance = sum((interval - mean) ** 2 for interval in intervals) / len(intervals)
    coefficient_of_variation = variance**0.5 / mean
    return round(mean, 2), round(coefficient_of_variation, 4)


def extract_features(
    messages: list[MessageObservation],
    config: ClassificationConfig,
) -> dict[str, FeatureValue]:
    repetition_ratio = calculate_repetition_ratio(messages)
    mean_interval, coefficient_of_variation = calculate_interval_statistics(
        calculate_intervals(messages)
    )
    return {
        "observation_count": len(messages),
        "repetition_ratio": round(repetition_ratio, 4),
        "repetition_detected": repetition_ratio >= config.repetition.threshold,
        "mean_interval_seconds": mean_interval,
        "interval_coefficient_of_variation": coefficient_of_variation,
        "regularity_detected": (
            coefficient_of_variation is not None
            and coefficient_of_variation
            <= config.regularity.max_coefficient_of_variation
        ),
    }
