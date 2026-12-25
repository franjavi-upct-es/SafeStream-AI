# services/nlp-worker/nlp_worker/config.py
"""nlp-worker settings: shared settings plus `WORKER_*`."""

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from safestream_common.config import (
    ConsumerSettings,
    KafkaSettings,
    ServiceSettings,
    TopicSettings,
)
from safestream_db.settings import DatabaseSettings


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
    # Intra-op threads for torch; unset = torch default (all cores).
    torch_threads: int | None = Field(default=None, ge=1, le=256)
    # Bearer token for POST /v1/explain (word highlighting for auditor,
    # called by the api-gateway).
    explain_token: SecretStr = Field(min_length=24)
    explain_max_chars: int = Field(default=2_000, ge=1, le=20_000)
    explain_max_words: int = Field(default=64, ge=1, le=256)
    # Explanations wait for each other (one at a time, next to inference).
    explain_timeout_s: float = Field(default=10.0, gt=0, le=120)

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
    topics: TopicSettings
    worker: WorkerSettings

    @classmethod
    def from_env(cls) -> "AppSettings":
        return cls(
            service=ServiceSettings(),  # type: ignore[call-arg]
            kafka=KafkaSettings(),  # type: ignore[call-arg]
            consumer=ConsumerSettings(),  # type: ignore[call-arg]
            database=DatabaseSettings(),  # type: ignore[call-arg]
            topics=TopicSettings(),
            worker=WorkerSettings(),  # type: ignore[call-arg]
        )
