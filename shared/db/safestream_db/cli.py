# shared/db/safestream_db/cli.py
"""`safestream-db`: schema migrations and role management.

    safestream-db migrate   wait for the server, upgrade to head, converge the
                            service roles and the retention policy
    safestream-db current   print the applied revision
    safestream-db check     exit 1 if the database differs from `tables.metadata`

Connects with `POSTGRES_*` (the database owner). `migrate` also needs
`POSTGRES_ROLE_PASSWORD_<SERVICE>` for every service role and `RETENTION_*`.
Output is JSON lines, like every other SafeStream process.
"""

import argparse
import asyncio
import sys
from pathlib import Path
from typing import Any

from alembic import command
from alembic.autogenerate import compare_metadata
from alembic.config import Config
from alembic.migration import MigrationContext
from pydantic import SecretStr
from sqlalchemy import Connection, func, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import (
    AsyncConnection,
    AsyncEngine,
    create_async_engine,
)

from safestream_common.logging import configure_logging, get_logger
from safestream_common.retry import RetryPolicy, retry_async
from safestream_db.roles import (
    SERVICE_GRANTS,
    ensure_role,
    grant,
    retire_legacy_role,
    role_name,
)
from safestream_db.settings import (
    DatabaseSettings,
    RetentionSettings,
    RoleSettings,
)
from safestream_db.tables import metadata, retention_policy

_log = get_logger("safestream_db")

MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"
# Arbitrary, stable key: serializes concurrent `migrate` runs.
MIGRATION_LOCK_KEY = 0x5AFE57
# Role and database of the MLflow registry.
MLFLOW = "mlflow"


def alembic_config() -> Config:
    config = Config()
    config.set_main_option("script_location", str(MIGRATIONS_DIR))
    return config


def _engine(settings: DatabaseSettings) -> AsyncEngine:
    return create_async_engine(
        settings.url(),
        pool_size=1,
        connect_args={"timeout": settings.connect_timeout_s},
    )


async def wait_for_database(engine: AsyncEngine, policy: RetryPolicy) -> None:
    async def ping() -> None:
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))

    await retry_async(
        "connect postgres", ping, policy=policy, retry_on=(Exception,)
    )


def _upgrade(connection: Connection, config: Config) -> None:
    config.attributes["connection"] = connection
    command.upgrade(config, "head")


def _current(connection: Connection) -> str | None:
    return MigrationContext.configure(connection).get_current_revision()


def _diff(connection: Connection) -> list[Any]:
    context = MigrationContext.configure(
        connection, opts={"compare_type": True, "compare_server_default": True}
    )
    return list(compare_metadata(context, metadata))


async def _converge_roles(
    conn: AsyncConnection, roles: RoleSettings, database: str
) -> list[str]:
    created = []
    # By default everybody may connect to every database.
    ident = await conn.scalar(
        text("SELECT quote_ident(:name)"), {"name": database}
    )
    await conn.execute(text(f"REVOKE CONNECT ON DATABASE {ident} FROM PUBLIC"))
    for service, password in roles.passwords().items():
        name = role_name(service)
        if await ensure_role(conn, name, password):
            created.append(name)
        await grant(conn, name, SERVICE_GRANTS[service], database)
    return created


async def _set_retention(
    conn: AsyncConnection, retention: RetentionSettings
) -> None:
    values = {
        "content_days": retention.content_days,
        "review_days": retention.review_days,
    }
    await conn.execute(
        insert(retention_policy)
        .values(id=1, **values)
        .on_conflict_do_update(
            index_elements=["id"], set_={**values, "updated_at": func.now()}
        )
    )


async def _ensure_mlflow_database(
    engine: AsyncEngine, password: SecretStr
) -> None:
    """A role and database for the MLflow registry, apart from our own.

    MLflow manages its own schema, so its role owns that database and has no
    access at all to the moderation one.
    """
    async with engine.begin() as conn:
        await ensure_role(conn, MLFLOW, password.get_secret_value())
        exists = await conn.scalar(
            text("SELECT 1 FROM pg_database WHERE datname = :name"),
            {"name": MLFLOW},
        )
    if not exists:
        # CREATE DATABASE refuses to run inside a transaction.
        async with engine.connect() as raw:
            conn = await raw.execution_options(isolation_level="AUTOCOMMIT")
            await conn.execute(text(f"CREATE DATABASE {MLFLOW} OWNER {MLFLOW}"))
            await conn.execute(
                text(f"REVOKE CONNECT ON DATABASE {MLFLOW} FROM PUBLIC")
            )


async def migrate(
    settings: DatabaseSettings,
    roles: RoleSettings,
    retention: RetentionSettings,
    *,
    connect_policy: RetryPolicy = RetryPolicy(
        attempts=15, base_delay_s=0.5, max_delay_s=4
    ),
) -> str | None:
    engine = _engine(settings)
    try:
        await wait_for_database(engine, connect_policy)
        async with engine.begin() as conn:
            await conn.execute(
                text("SELECT pg_advisory_xact_lock(:key)"),
                {"key": MIGRATION_LOCK_KEY},
            )
            before = await conn.run_sync(_current)
            await conn.run_sync(_upgrade, alembic_config())
            after = await conn.run_sync(_current)
            created = await _converge_roles(conn, roles, settings.db)
            retired = await retire_legacy_role(conn)
            await _set_retention(conn, retention)
        if roles.mlflow is not None:
            await _ensure_mlflow_database(engine, roles.mlflow)
        _log.info(
            "migrated",
            revision_before=before,
            revision=after,
            roles=len(SERVICE_GRANTS),
            roles_created=created,
            legacy_role_retired=retired,
            content_days=retention.content_days,
            review_days=retention.review_days,
        )
        return after
    finally:
        await engine.dispose()


async def current(settings: DatabaseSettings) -> str | None:
    engine = _engine(settings)
    try:
        async with engine.connect() as conn:
            return await conn.run_sync(_current)
    finally:
        await engine.dispose()


async def check(settings: DatabaseSettings) -> list[Any]:
    engine = _engine(settings)
    try:
        async with engine.connect() as conn:
            return await conn.run_sync(_diff)
    finally:
        await engine.dispose()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="safestream-db")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("migrate", help="upgrade to head, sync roles and retention")
    sub.add_parser("current", help="print the applied revision")
    sub.add_parser("check", help="fail if the schema drifted from the models")
    args = parser.parse_args(argv)

    configure_logging("db-migrate", "INFO")
    settings = DatabaseSettings()  # type: ignore[call-arg]
    if args.command == "migrate":
        asyncio.run(
            migrate(settings, RoleSettings(), RetentionSettings())  # type: ignore[call-arg]
        )
        return 0
    if args.command == "current":
        _log.info("current_revision", revision=asyncio.run(current(settings)))
        return 0
    diffs = asyncio.run(check(settings))
    if diffs:
        _log.error("schema_drift", differences=[repr(d) for d in diffs])
        return 1
    _log.info("schema_in_sync")
    return 0


if __name__ == "__main__":
    sys.exit(main())
