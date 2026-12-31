# shared/python/safestream_common/config.py
"""Environment-driven settings shared by every service.

Nothing here defaults to a host, port, credential or model path (rule 1):
those values are required and must come from the environment (`.env`, Docker
secrets or the orchestrator). Topic names do have defaults because they are
part of the contract, not of the deployment.
"""

from __future__ import annotations

from pathlib import Path
from typing import Literal, Self

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

Environment = Literal["local", "ci", "staging", "production"]
LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]

_BASE_CONFIG = SettingsConfigDict(
    env_file=None,
    case_sensitive=False,
    extra="ignore",
    frozen=True,
)


class ServiceSettings(BaseSettings):
    """Identity, logging and tracing settings every service needs."""

    model_config = _BASE_CONFIG

    service_name: str = Field(min_length=1, max_length=64)
    service_version: str = Field(default="0.0.0", min_length=1)
    environment: Environment = "local"
    log_level: LogLevel = "INFO"

    otel_enabled: bool = False
    # Standard OpenTelemetry variable name, so the SDK's own tooling agrees.
    otel_exporter_otlp_endpoint: str | None = None
    otel_traces_sampler_ratio: float = Field(default=1.0, ge=0.0, le=1.0)
    otel_metric_export_interval_ms: int = Field(default=10_000, ge=1_000)

    @model_validator(mode="after")
    def _endpoint_required_when_enabled(self) -> Self:
        if self.otel_enabled and not self.otel_exporter_otlp_endpoint:
            raise ValueError(
                "OTEL_EXPORTER_OTLP_ENDPOINT is required when OTEL_ENABLED=true"
            )
        return self


SecurityProtocol = Literal["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"]


class KafkaSettings(BaseSettings):
    """Connection settings for the Kafka API (Redpanda locally)."""

    model_config = SettingsConfigDict(**_BASE_CONFIG, env_prefix="KAFKA_")

    bootstrap_servers: str = Field(min_length=1)
    client_id: str = Field(min_length=1)
    security_protocol: SecurityProtocol = "PLAINTEXT"
    sasl_mechanism: (
        Literal["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"] | None
    ) = None
    sasl_username: str | None = None
    sasl_password: SecretStr | None = None
    # CA bundle for the TSL protocols; unset = the system trust store.
    ssl_cafile: Path | None = None
    request_timeout_ms: int = Field(default=30_000, gt=0)

    @model_validator(mode="after")
    def _sasl_is_complete(self) -> Self:
        if self.security_protocol.startswith("SASL_") and not (
            self.sasl_mechanism and self.sasl_username and self.sasl_password
        ):
            raise ValueError(
                "KAFKA_SASL_MECHANISM, KAFKA_SASL_USERNAME and "
                "KAFKA_SASL_PASSWORD are required for SASL protocols"
            )
        return self


class ConsumerSettings(BaseSettings):
    """Kafka consumer-group settings (environment prefix `KAFKA_CONSUMER_`).

    Offsets are always committed manually, after a message has been handled
    or dead-lettered, so delivery is at-least-once (rule 6).
    """

    model_config = SettingsConfigDict(
        **_BASE_CONFIG, env_prefix="KAFKA_CONSUMER_"
    )

    group_id: str = Field(min_length=1, max_length=128)
    auto_offset_reset: Literal["earliest", "latest"] = "earliest"
    max_poll_records: int = Field(default=50, ge=1, le=10_000)
    poll_timeout_ms: int = Field(default=1_000, ge=10)
    # Partitions handled at the same time; more than TOPIC_PARTITIONS per
    # subscribed topic has no effect.
    concurrency: int = Field(default=1, ge=1, le=64)
    # Inference on CPU can be slow; stay in the group while a batch runs.
    max_poll_interval_ms: int = Field(default=300_000, ge=1_000)
    session_timeout_ms: int = Field(default=30_000, ge=1_000)
    heartbeat_interval_ms: int = Field(default=3_000, ge=100)
    # Readiness fails when the poll loop has not completed a poll for this long.
    stall_after_s: float = Field(default=60.0, gt=0)
    retry_attempts: int = Field(default=3, ge=1)
    retry_base_delay_s: float = Field(default=0.5, ge=0)
    retry_max_delay_s: float = Field(default=10.0, gt=0)


class ObjectStorageSettings(BaseSettings):
    """S3-compatible object storage: MinIO locally, S3 in production.

    `endpoint_url` is required for MinIO and must be left unset for AWS S3.
    Credentials are always explicit; services never fall back to ambient AWS
    credentials, so a misconfigured local stack fails fast instead of reaching
    a real account.
    """

    model_config = SettingsConfigDict(**_BASE_CONFIG, env_prefix="S3_")

    endpoint_url: str | None = None
    region: str = Field(min_length=1)
    access_key_id: SecretStr
    secret_access_key: SecretStr
    bucket_raw_media: str = "raw-media"
    bucket_quarantine: str = "quarantine"
    bucket_exports: str = "exports"
    # MinIO needs path-style addressing (http://minio:9000/bucket/key)
    force_path_style: bool = True


class QdrantSettings(BaseSettings):
    """Vector store connection (environment prefix `QDRANT_`, ADR-0002).

    Writers (embedding-worker) get the read-write key; readers (api-gateway)
    the read-only key. Both are required: Qdrant never runs without auth.
    """

    model_config = SettingsConfigDict(**_BASE_CONFIG, env_prefix="QDRANT_")

    url: str = Field(min_length=1)
    api_key: SecretStr
    collection: str = Field(
        default="moderated_content_embeddings", min_length=1
    )
    timeout_s: float = Field(default=10.0, gt=0)


class RedisSettings(BaseSettings):
    """Redis: rate-limit counters and pub/sub fan-out (ADR-0005).

    Holds no system-of-record data; a password is always required.
    """

    model_config = SettingsConfigDict(**_BASE_CONFIG, env_prefix="REDIS_")

    host: str = Field(min_length=1)
    port: int = Field(ge=1, le=65535)
    password: SecretStr
    db: int = Field(default=0, ge=0, le=15)
    tls: bool = False
    # Channels are `<prefix>:<name>`, so several stacks can share a server
    channel_prefix: str = Field(
        default="safestream", pattern=r"^[a-z0-9_.-]{1,32}$"
    )
    timeout_s: float = Field(default=2.0, gt=0, le=30)

    def channel(self, name: str) -> str:
        return f"{self.channel_prefix}:{name}"


class TopicSettings(BaseSettings):
    """Topic names (ARCHITECTURE.md section 5). Override with TOPIC_<NAME>."""

    model_config = SettingsConfigDict(**_BASE_CONFIG, env_prefix="TOPIC_")

    raw: str = "content.raw"
    nlp_results: str = "content.nlp.results"
    cv_results: str = "content.cv.results"
    embedding_results: str = "content.embedding.results"
    decisions: str = "content.decisions"
    audit: str = "content.audit"
    dlq: str = "content.dlq"
    ground_truth: str = "content.ground_truth"

    def all(self) -> list[str]:
        """Every topic, in declaration order."""
        return [str(v) for v in self.model_dump().values()]
