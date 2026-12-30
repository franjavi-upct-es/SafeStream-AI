# shared/db/safestream_db/settings.py
"""PostgreSQL settings. Every value comes from the environment (rule 1)."""

from typing import Annotated

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import URL

RolePassword = Annotated[SecretStr, Field(min_length=12)]

_CONFIG = SettingsConfigDict(
    env_prefix="POSTGRES_",
    env_file=None,
    case_sensitive=False,
    extra="ignore",
    frozen=True,
)


class DatabaseSettings(BaseSettings):
    """How a service connects: with its own role (safestream_db.roles)."""

    model_config = _CONFIG

    host: str = Field(min_length=1)
    port: int = Field(ge=1, le=65535)
    db: str = Field(min_length=1)
    user: str = Field(min_length=1)
    password: SecretStr
    pool_size: int = Field(default=5, ge=1, le=100)
    connect_timeout_s: float = Field(default=10.0, gt=0)

    def url(self) -> URL:
        # URL.create escapes credentials; never format them into a string.
        return URL.create(
            "postgresql+asyncpg",
            username=self.user,
            password=self.password.get_secret_value(),
            host=self.host,
            port=self.port,
            database=self.db,
        )


class RoleSettings(BaseSettings):
    """Passwords of the per-service roles (`POSTGRES_ROLE_PASSWORD_<SERVICE>`).

    `mlflow` is optional: with it, `migrate` also creates the `mlflow` role
    and a database it owns, for the model registry.
    """

    model_config = SettingsConfigDict(
        **{**_CONFIG, "env_prefix": "POSTGRES_ROLE_PASSWORD_"}
    )

    nlp_worker: RolePassword
    cv_worker: RolePassword
    embedding_worker: RolePassword
    decision_engine: RolePassword
    api_gateway: RolePassword
    mlops_worker: RolePassword
    mlflow: RolePassword | None = None

    def passwords(self) -> dict[str, str]:
        """service -> password, for the services in `SERVICE_GRANTS`."""
        return {
            name: getattr(self, name).get_secret_value()
            for name in type(self).model_fields
            if name != "mlflow"
        }


class RetentionSettings(BaseSettings):
    """How long personal data is kept (ADR-0022)."""

    model_config = SettingsConfigDict(**{**_CONFIG, "env_prefix": "RETENTION_"})

    content_days: int = Field(ge=1, le=3650)
    # At least six months, so an appeal still finds who decided and why.
    review_days: int = Field(ge=184, le=3650)
