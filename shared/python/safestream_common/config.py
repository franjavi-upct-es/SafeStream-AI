# shared/python/safestream_common/config.py
"""Environment-driven settings shared by every service.

Nothing here defaults to a host, port, credential or model path (rule 1):
those values are required and must come from the environment (`.env`, Docker
secrets or the orchestrator). Topic names do have defaults because they are
part of the contract, not of the deployment.
"""

from __future__ import annotations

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
