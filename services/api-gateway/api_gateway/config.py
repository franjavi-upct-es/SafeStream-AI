# services/api-gateway/api_gateway/config.py
"""api-gateway settings: shared settings plus `GATEWAY_*` and `EMBEDDING_*`."""

from dataclasses import dataclass

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from api_gateway.auth import ApiClient, parse_clients
from safestream_common.config import QdrantSettings, ServiceSettings

_CONFIG = {
    "env_file": None,
    "case_sensitive": False,
    "extra": "ignore",
    "frozen": True,
}


class GatewaySettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="GATEWAY_", **_CONFIG)  # type: ignore[typeddict-item]

    http_port: int = Field(ge=1, le=65535)
    # name:scope[+scope]:sha256, comma-separated (api_gateway.auth).
    api_keys: SecretStr
    search_default_limit: int = Field(default=10, ge=1, le=100)
    search_max_limit: int = Field(default=50, ge=1, le=100)
    search_max_query_chars: int = Field(default=1_000, ge=1, le=10_000)

    @field_validator("api_keys")
    @classmethod
    def _parse_keys(cls, value: SecretStr) -> SecretStr:
        if not parse_clients(value.get_secret_value()):
            raise ValueError("at least one API key entry is required")
        return value

    def clients(self) -> tuple[ApiClient, ...]:
        return parse_clients(self.api_keys.get_secret_value())


class EmbeddingServiceSettings(BaseSettings):
    """Where query text is embedded: embedding-worker's POST /v1/embed."""

    model_config = SettingsConfigDict(env_prefix="EMBEDDING_", **_CONFIG)  # type: ignore[typeddict-item]

    url: str = Field(min_length=1, pattern=r"^https?://")
    token: SecretStr = Field(min_length=24)
    timeout_s: float = Field(default=5.0, gt=0, le=60)


@dataclass(frozen=True, slots=True)
class AppSettings:
    service: ServiceSettings
    gateway: GatewaySettings
    embedding: EmbeddingServiceSettings
    qdrant: QdrantSettings

    @classmethod
    def from_env(cls) -> "AppSettings":
        return cls(
            service=ServiceSettings(),  # type: ignore[call-arg]
            gateway=GatewaySettings(),  # type: ignore[call-arg]
            embedding=EmbeddingServiceSettings(),  # type: ignore[call-arg]
            qdrant=QdrantSettings(),  # type: ignore[call-arg]
        )
