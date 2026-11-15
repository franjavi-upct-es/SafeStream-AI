# shared/db/safestream_db/cli.py
"""`safestream-db`: schema migrations and role management.

    safestream-db migrate   wait for the server, upgrade to head, sync the app role
    safestream-db current   print the applied revision
    safestream-db check     exit 1 if the database differs from `tables.metadata`

Connects with `POSTGRES_*` (the database owner). `migrate` also needs
`POSTGRES_APP_USER` / `POSTGRES_APP_PASSWORD` for the application role.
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
from sqlalchemy import Connection, text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from safestream_common.logging import configure_logging, get_logger
from safestream_common.retry import RetryPolicy, retry_async
from safestream_db.roles import ensure_app_role, grant_table_privileges
from safestream_db.settings import AppRoleSettings, DatabaseSettings
from safestream_db.tables import metadata

_log = get_logger("safestream_db")

MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"
# Arbitrary, stable key: serializes concurrent `migrate` runs.
MIGRATION_LOCK_KEY = 0x5AFE57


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


async def migrate(
    settings: DatabaseSettings,
    role: AppRoleSettings,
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
            created = await ensure_app_role(conn, role, settings.db)
            await grant_table_privileges(conn, role.app_user)
        _log.info(
            "migrated",
            revision_before=before,
            revision=after,
            app_role=role.app_user,
            app_role_created=created,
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
    sub.add_parser("migrate", help="upgrade to head and sync the app role")
    sub.add_parser("current", help="print the applied revision")
    sub.add_parser("check", help="fail if the schema drifted from the models")
    args = parser.parse_args(argv)

    configure_logging("db-migrate", "INFO")
    settings = DatabaseSettings()  # type: ignore[call-arg]
    if args.command == "migrate":
        asyncio.run(migrate(settings, AppRoleSettings()))  # type: ignore[call-arg]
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
