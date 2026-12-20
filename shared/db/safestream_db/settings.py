# shared/db/safestream_db/settings.py
"""PostgreSQL settings. Every value comes from the environment (rule 1)."""

import re
from typing import Self

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import URL

_ROLE = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")

_CONFIG = SettingsConfigDict(
    env_prefix="POSTGRES_",
    env_file=None,
    case_sensitive=False,
    extra="ignore",
    frozen=True,
)


class DatabaseSettings(BaseSettings):
    """How a service connects. Services use the application role."""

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


class AppRoleSettings(BaseSettings):
    """The least-privilege role `safestream-db migrate` maintains."""

    model_config = _CONFIG

    app_user: str
    app_password: SecretStr = Field(min_length=12)

    @model_validator(mode="after")
    def _valid_role_name(self) -> Self:
        if not _ROLE.fullmatch(self.app_user):
            raise ValueError(
                "POSTGRES_APP_USER must be a lowercase identifier "
                "([a-z_][a-z0-9_]*, at most 63 characters)"
            )
        return self
