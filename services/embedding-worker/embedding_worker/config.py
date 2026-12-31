# services/embedding-worker/embedding_worker/config.py
"""embedding-worker settings: shared settings plus `WORKER_*`."""

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from safestream_common.config import (
    ConsumerSettings,
    KafkaSettings,
    QdrantSettings,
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
    torch_threads: int | None = Field(default=None, ge=1, le=256)
    # Sanctioned neighbours reported per item (the result schema allows 10).
    neighbours_limit: int = Field(default=5, ge=1, le=10)
    # Report neighbours from the similarity up; the policy's own
    # `semantic_override.min_similarity` decides whether one escalates.
    neighbour_min_similarity: float = Field(default=0.80, gt=0.0, le=1.0)
    # Points older than this are deleted unless sanctioned (ADR-0023). Compose
    # passes RETENTION_CONTENT_DAYS: a vector does not outlive its text.
    retention_days: int = Field(ge=1)
    retention_interval_s: float = Field(default=3600.0, gt=0)
    # Bearer token for POST /v1/embed (internal callers such as api-gateway).
    embed_token: SecretStr = Field(min_length=24)
    embed_max_texts: int = Field(default=16, ge=1, le=256)
    embed_max_chars: int = Field(default=2_000, ge=1, le=100_000)

    @field_validator("torch_threads", mode="before")
    @classmethod
    def _empty_is_unset(cls, value: Any) -> Any:
        return None if value == "" else value


@dataclass(frozen=True, slots=True)
class AppSettings:
    service: ServiceSettings
    kafka: KafkaSettings
    consumer: ConsumerSettings
    database: DatabaseSettings
    qdrant: QdrantSettings
    topics: TopicSettings
    worker: WorkerSettings

    @classmethod
    def from_env(cls) -> "AppSettings":
        return cls(
            service=ServiceSettings(),  # type: ignore[call-arg]
            kafka=KafkaSettings(),  # type: ignore[call-arg]
            consumer=ConsumerSettings(),  # type: ignore[call-arg]
            database=DatabaseSettings(),  # type: ignore[call-arg]
            qdrant=QdrantSettings(),  # type: ignore[call-arg]
            topics=TopicSettings(),
            worker=WorkerSettings(),  # type: ignore[call-arg]
        )
