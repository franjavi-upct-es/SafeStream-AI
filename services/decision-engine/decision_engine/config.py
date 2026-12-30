# services/decision-engine/decision_engine/config.py
"""decision-engine settings: shared settings plus `ENGINE_*`."""

from dataclasses import dataclass
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from safestream_common.config import (
    ConsumerSettings,
    KafkaSettings,
    RedisSettings,
    ServiceSettings,
    TopicSettings,
)
from safestream_db.settings import DatabaseSettings


class EngineSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="ENGINE_",
        env_file=None,
        case_sensitive=False,
        extra="ignore",
        frozen=True,
    )

    http_port: int = Field(ge=1, le=65535)
    policy_path: Path
    sweep_interval_s: float = Field(default=1.0, gt=0, le=60)
    sweep_batch: int = Field(default=100, ge=1, le=10_000)
    # How long a claimed expired item is reserved before another replica may
    # retry it.
    lease_s: float = Field(default=30.0, gt=0)
    # Announce verdicts on Redis for live views (needs REDIS_*)
    fanout_enabled: bool = True
    # Mask e-mails, phones, cards, IBANs and IPs in the stored text (ADR-0022).
    redact_pii: bool = True


@dataclass(frozen=True, slots=True)
class AppSettings:
    service: ServiceSettings
    kafka: KafkaSettings
    consumer: ConsumerSettings
    database: DatabaseSettings
    topics: TopicSettings
    engine: EngineSettings
    redis: RedisSettings | None = None

    @classmethod
    def from_env(cls) -> "AppSettings":
        engine = EngineSettings()  # type: ignore[call-arg]
        return cls(
            service=ServiceSettings(),  # type: ignore[call-arg]
            kafka=KafkaSettings(),  # type: ignore[call-arg]
            consumer=ConsumerSettings(),  # type: ignore[call-arg]
            database=DatabaseSettings(),  # type: ignore[call-arg]
            topics=TopicSettings(),
            engine=engine,
            redis=RedisSettings() if engine.fanout_enabled else None,  # type: ignore[call-arg]
        )
