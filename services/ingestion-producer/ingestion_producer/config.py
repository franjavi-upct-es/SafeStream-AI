# services/ingestion-producer/ingestion_producer/config.py
"""Producer-specific settings (environment prefix `PRODUCER_`).

Shared settings (service identity, Kafka, S3, topics) come from
`safestream_common.config`; `AppSettings.from_env()` loads them all.
"""

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, Self

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from safestream_common.config import (
    KafkaSettings,
    ObjectStorageSettings,
    ServiceSettings,
    TopicSettings,
)

TextSourceName = Literal["synthetic", "jigsaw"]
ImageSourceName = Literal["synthetic", "directory", "disabled"]


class ProducerSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="PRODUCER_",
        env_file=None,
        case_sensitive=False,
        extra="ignore",
        frozen=True,
    )

    http_port: int = Field(ge=1, le=65535)
    events_per_second: float = Field(gt=0, le=10_000)
    max_events: int = Field(default=0, ge=0)
    image_ratio: float = Field(default=0.25, ge=0.0, le=1.0)
    text_source: TextSourceName = "synthetic"
    image_source: ImageSourceName = "synthetic"
    jigsaw_csv: Path | None = None
    image_dir: Path | None = None
    loop: bool = True
    seed: int | None = None

    retry_attempts: int = Field(default=5, ge=1)
    retry_base_delay_s: float = Field(default=0.2, ge=0)
    retry_max_delay_s: float = Field(default=5.0, gt=0)
    max_image_bytes: int = Field(default=10 * 1024 * 1024, gt=0)
    shutdown_timeout_s: float = Field(default=10.0, gt=0)

    @field_validator("jigsaw_csv", "image_dir", "seed", mode="before")
    @classmethod
    def _empty_is_unset(cls, value: Any) -> Any:
        # Compose passes `${VAR:-}` through as an empty string.
        return None if value == "" else value

    @model_validator(mode="after")
    def _sources_have_paths(self) -> Self:
        if self.text_source == "jigsaw" and self.jigsaw_csv is None:
            raise ValueError(
                "PRODUCER_JIGSAW_CSV is required when PRODUCER_TEXT_SOURCE=jigsaw"
            )
        if self.image_source == "directory" and self.image_dir is None:
            raise ValueError(
                "PRODUCER_IMAGE_DIR is required when PRODUCER_IMAGE_SOURCE=directory"
            )
        return self

    @property
    def effective_image_ratio(self) -> float:
        """Image share actually used: 0 when images are disabled."""
        return 0.0 if self.image_source == "disabled" else self.image_ratio


@dataclass(frozen=True, slots=True)
class AppSettings:
    service: ServiceSettings
    kafka: KafkaSettings
    storage: ObjectStorageSettings
    topics: TopicSettings
    producer: ProducerSettings

    @classmethod
    def from_env(cls) -> "AppSettings":
        return cls(
            service=ServiceSettings(),  # type: ignore[call-arg]
            kafka=KafkaSettings(),  # type: ignore[call-arg]
            storage=ObjectStorageSettings(),  # type: ignore[call-arg]
            topics=TopicSettings(),
            producer=ProducerSettings(),  # type: ignore[call-arg]
        )
