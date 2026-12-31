# services/api-gateway/api_gateway/config.py
"""api-gateway settings: shared settings plus `GATEWAY_*`, `EMBEDDING_*` and
`EXPLAIN_*` (the internal worker endpoints)."""

from dataclasses import dataclass
from typing import Annotated

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

from safestream_common.config import (
    KafkaSettings,
    ObjectStorageSettings,
    QdrantSettings,
    RedisSettings,
    ServiceSettings,
    TopicSettings,
)
from safestream_db.settings import DatabaseSettings

_CONFIG = {
    "env_file": None,
    "case_sensitive": False,
    "extra": "ignore",
    "frozen": True,
}


class GatewaySettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="GATEWAY_", **_CONFIG)  # type: ignore[typeddict-item]

    http_port: int = Field(ge=1, le=65535)
    # Browser origins allowed to open the WebSocket (comma-separated). The UI
    # is served from the same origin through its proxy (ADR-0019).
    allowed_origins: Annotated[tuple[str, ...], NoDecode] = Field(min_length=1)
    # API keys are looked up in PostgreSQL and cached this long; a revoked
    # key stops working within this delay.
    auth_cache_ttl_s: float = Field(default=30.0, ge=0, le=600)
    # Redis down: serve without limits (True) or refuse with 503 (False).
    rate_limit_fail_open: bool = True
    # How long a request waits for Kafka before it gets a 503.
    publish_timeout_s: float = Field(default=5.0, gt=0, le=60)
    search_default_limit: int = Field(default=10, ge=1, le=100)
    search_max_limit: int = Field(default=50, ge=1, le=100)
    search_max_query_chars: int = Field(default=1_000, ge=1, le=10_000)
    queue_max_limit: int = Field(default=100, ge=1, le=500)
    ingest_max_text_chars: int = Field(default=10_000, ge=1, le=100_000)
    ingest_max_image_bytes: int = Field(default=5 * 1024 * 1024, ge=1024)
    media_max_bytes: int = Field(default=10 * 1024 * 1024, ge=1024)
    explanation_cache_ttl_s: int = Field(default=86_400, ge=0)
    ws_auth_timeout_s: float = Field(default=5.0, gt=0, le=60)
    ws_heartbeat_s: float = Field(default=20.0, gt=0, le=300)
    ws_queue_size: int = Field(default=256, ge=8, le=10_000)
    ws_max_connections_per_client: int = Field(default=5, ge=1, le=100)

    @field_validator("allowed_origins", mode="before")
    @classmethod
    def _split(cls, value: object) -> object:
        if isinstance(value, str):
            return tuple(
                o.strip().rstrip("/") for o in value.split(",") if o.strip()
            )
        return value

    @field_validator("allowed_origins")
    @classmethod
    def _http_origins(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        bad = [o for o in value if not o.startswith(("http://", "https://"))]
        if bad:
            raise ValueError(
                f"origins must start with http:// or https://: {bad}"
            )
        return value


class InternalServiceSettings(BaseSettings):
    """A worker's internal endpoint: URL plus bearer token."""

    url: str = Field(min_length=1, pattern=r"^https?://")
    token: SecretStr = Field(min_length=24)
    timeout_s: float = Field(default=5.0, gt=0, le=60)


class EmbeddingServiceSettings(InternalServiceSettings):
    """embedding-worker's POST /v1/embed (query embedding for search)."""

    model_config = SettingsConfigDict(env_prefix="EMBEDDING_", **_CONFIG)  # type: ignore[typeddict-item]


class ExplainServiceSettings(InternalServiceSettings):
    """nlp-worker's POST /v1/explain (word highlighting)."""

    model_config = SettingsConfigDict(env_prefix="EXPLAIN_", **_CONFIG)  # type: ignore[typeddict-item]

    timeout_s: float = Field(default=15.0, gt=0, le=120)


@dataclass(frozen=True, slots=True)
class AppSettings:
    service: ServiceSettings
    gateway: GatewaySettings
    embedding: EmbeddingServiceSettings
    explain: ExplainServiceSettings
    qdrant: QdrantSettings
    database: DatabaseSettings
    redis: RedisSettings
    kafka: KafkaSettings
    storage: ObjectStorageSettings
    topics: TopicSettings

    @classmethod
    def from_env(cls) -> "AppSettings":
        return cls(
            service=ServiceSettings(),  # type: ignore[call-arg]
            gateway=GatewaySettings(),  # type: ignore[call-arg]
            embedding=EmbeddingServiceSettings(),  # type: ignore[call-arg]
            explain=ExplainServiceSettings(),  # type: ignore[call-arg]
            qdrant=QdrantSettings(),  # type: ignore[call-arg]
            database=DatabaseSettings(),  # type: ignore[call-arg]
            redis=RedisSettings(),  # type: ignore[call-arg]
            kafka=KafkaSettings(),  # type: ignore[call-arg]
            storage=ObjectStorageSettings(),  # type: ignore[call-arg]
            topics=TopicSettings(),
        )
