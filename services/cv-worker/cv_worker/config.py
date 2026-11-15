# services/cv-worker/cv_worker/config.py
"""cv-worker settings: shared settings plus `WORKER_*`."""

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from safestream_common.config import (
    ConsumerSettings,
    KafkaSettings,
    ObjectStorageSettings,
    ServiceSettings,
    TopicSettings,
)
from safestream_db.settings import DatabaseSettings
from safestream_ml.inference.cv_predictor import DEFAULT_MAX_PIXELS


class WorkerSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="WORKER_",
        env_file=None,
        case_sensitive=False,
        extra="ignore",
        frozen=True,
    )

    http_port: int = Field(ge=1, le=65535)
    models_config_path: Path
    torch_threads: int | None = Field(default=None, ge=1, le=256)
    # Matches the producer's upload limit; larger objects go to the DLQ.
    max_media_bytes: int = Field(default=10 * 1024 * 1024, gt=0)
    max_pixels: int = Field(default=DEFAULT_MAX_PIXELS, gt=0)

    @field_validator("torch_threads", mode="before")
    @classmethod
    def _empty_is_unset(cls, value: Any) -> Any:
        # Compose passes `${VAR:-}` through as an empty string.
        return None if value == "" else value


@dataclass(frozen=True, slots=True)
class AppSettings:
    service: ServiceSettings
    kafka: KafkaSettings
    consumer: ConsumerSettings
    database: DatabaseSettings
    storage: ObjectStorageSettings
    topics: TopicSettings
    worker: WorkerSettings

    @classmethod
    def from_env(cls) -> "AppSettings":
        return cls(
            service=ServiceSettings(),  # type: ignore[call-arg]
            kafka=KafkaSettings(),  # type: ignore[call-arg]
            consumer=ConsumerSettings(),  # type: ignore[call-arg]
            database=DatabaseSettings(),  # type: ignore[call-arg]
            storage=ObjectStorageSettings(),  # type: ignore[call-arg]
            topics=TopicSettings(),
            worker=WorkerSettings(),  # type: ignore[call-arg]
        )
