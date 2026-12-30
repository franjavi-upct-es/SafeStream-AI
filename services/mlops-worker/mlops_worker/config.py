# services/mlops-worker/mlops_worker/config.py
"""mlops-worker settings: shared settings plus `MLOPS_*`."""

from dataclasses import dataclass
from typing import Self

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from safestream_common.config import (
    ConsumerSettings,
    KafkaSettings,
    ServiceSettings,
    TopicSettings,
)
from safestream_db.settings import DatabaseSettings


class MlopsSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="MLOPS_",
        env_file=None,
        case_sensitive=False,
        extra="ignore",
        frozen=True,
    )

    http_port: int = Field(ge=1, le=65535)
    # How often models are checked, and over how much recent data.
    interval_s: float = Field(default=3600.0, gt=0)
    window_minutes: int = Field(default=24 * 60, ge=1)
    # The first results of a model version become its baseline. Below about
    # 200 samples PSI is mostly noise, so nothing is compared before that.
    baseline_size: int = Field(default=1000, ge=10, le=10_000)
    min_samples: int = Field(default=200, ge=10)
    max_samples: int = Field(default=5000, ge=10, le=100_000)
    # Labelled items needed before F1 may trigger a recommendation.
    min_labelled: int = Field(default=200, ge=1)
    min_f1: float = Field(default=0.6, ge=0, le=1)
    retention_interval_s: float = Field(default=3600.0, gt=0)

    @model_validator(mode="after")
    def _window_can_be_judged(self) -> Self:
        if self.max_samples < self.min_samples:
            raise ValueError("MLOPS_MAX_SAMPLES is below MLOPS_MIN_SAMPLES")
        if self.baseline_size < self.min_samples:
            raise ValueError("MLOPS_BASELINE_SIZE is below MLOPS_MIN_SAMPLES")
        return self


@dataclass(frozen=True, slots=True)
class AppSettings:
    service: ServiceSettings
    kafka: KafkaSettings
    consumer: ConsumerSettings
    database: DatabaseSettings
    topics: TopicSettings
    mlops: MlopsSettings

    @classmethod
    def from_env(cls) -> "AppSettings":
        return cls(
            service=ServiceSettings(),  # type: ignore[call-arg]
            kafka=KafkaSettings(),  # type: ignore[call-arg]
            consumer=ConsumerSettings(),  # type: ignore[call-arg]
            database=DatabaseSettings(),  # type: ignore[call-arg]
            topics=TopicSettings(),
            mlops=MlopsSettings(),  # type: ignore[call-arg]
        )
