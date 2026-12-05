from __future__ import annotations

import os
from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict, Field


class RepetitionConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    threshold: float = Field(ge=0, le=1)


class RegularityConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    max_coefficient_of_variation: float = Field(gt=0)


class CollectionConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    max_messages: int = Field(ge=1)
    observation_days: int = Field(ge=1)


class ClassificationConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    minimum_messages: int = Field(ge=1)
    repetition: RepetitionConfig
    regularity: RegularityConfig
    collection: CollectionConfig


def load_config(path: Path | None = None) -> ClassificationConfig:
    config_path = path or Path(
        os.getenv("CLASSIFICATION_CONFIG", "config/classification.yaml")
    )
    with config_path.open(encoding="utf-8") as file:
        data = yaml.safe_load(file)
    return ClassificationConfig.model_validate(data)
