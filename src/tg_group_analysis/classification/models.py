from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from ..models import Category

FeatureValue = int | float | bool | None


@dataclass(frozen=True)
class MessageObservation:
    text: str
    timestamp: datetime


@dataclass(frozen=True)
class ClassificationResult:
    category: Category
    reasons: list[str]
    features: dict[str, FeatureValue]
