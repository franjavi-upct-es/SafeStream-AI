# shared/db/safestream_db/roles.py
"""The least-privilege application role.

Services connect as this role, never as the database owner. It may read and
insert pipeline rows but never update, delete or alter them, so results,
decisions, policies, content and reviews stay immutable and auditable. The
exceptions are the decision engine's working table, `pending_decisions`,
and revoking an API client (`UPDATE (revoked_at)` on `api_clients`).
`safestream-db migrate` keeps the role in sync on every run.
"""

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from safestream_db.settings import AppRoleSettings

# table -> privileges granted to the application role
APP_PRIVILEGES: dict[str, tuple[str, ...]] = {
    "model_results": ("SELECT", "INSERT"),
    "policy_versions": ("SELECT", "INSERT"),
    "decisions": ("SELECT", "INSERT"),
    "pending_decisions": ("SELECT", "INSERT", "UPDATE", "DELETE"),
    "content_events": ("SELECT", "INSERT"),
    "api_clients": ("SELECT", "INSERT"),
    "audit_reviews": ("SELECT", "INSERT"),
}
# table -> {privilege: columns}: column-level grants on top of the above.
APP_COLUMN_PRIVILEGES: dict[str, dict[str, tuple[str, ...]]] = {
    "api_clients": {"UPDATE": ("revoked_at",)},
}
TABLE_PRIVILEGES = (
    "SELECT",
    "INSERT",
    "UPDATE",
    "DELETE",
    "TRUNCATE",
    "REFERENCES",
    "TRIGGER",
)


async def _quote_ident(conn: AsyncConnection, name: str) -> str:
    quoted = await conn.scalar(
        text("SELECT quote_ident(:name)"), {"name": name}
    )
    return str(quoted)


async def ensure_app_role(
    conn: AsyncConnection, role: AppRoleSettings, database: str
) -> bool:
    """Create or update the role. Returns True when it was created.

    Role DDL cannot take bind parameters, so identifiers and the password are
    quoted by the server (`quote_ident` / `quote_literal`), never by string
    formatting of user input.
    """
    ident = await _quote_ident(conn, role.app_user)
    password = await conn.scalar(
        text("SELECT quote_literal(:pw)"),
        {"pw": role.app_password.get_secret_value()},
    )
    exists = await conn.scalar(
        text("SELECT 1 FROM pg_roles WHERE rolname = :name"),
        {"name": role.app_user},
    )
    if exists:
        await conn.execute(
            text(f"ALTER ROLE {ident} WITH LOGIN PASSWORD {password}")
        )
    else:
        await conn.execute(
            text(
                f"CREATE ROLE {ident} WITH LOGIN NOSUPERUSER NOCREATEDB "
                f"NOCREATEROLE NOREPLICATION PASSWORD {password}"
            )
        )
    db_ident = await _quote_ident(conn, database)
    await conn.execute(
        text(f"GRANT CONNECT ON DATABASE {db_ident} TO {ident}")
    )
    await conn.execute(text(f"GRANT USAGE ON SCHEMA public TO {ident}"))
    return not exists


async def grant_table_privileges(
    conn: AsyncConnection, role_name: str
) -> None:
    ident = await _quote_ident(conn, role_name)
    for table, privileges in APP_PRIVILEGES.items():
        table_ident = await _quote_ident(conn, table)
        revoked = [p for p in TABLE_PRIVILEGES if p not in privileges]
        await conn.execute(
            text(f"REVOKE {', '.join(revoked)} ON {table_ident} FROM {ident}")
        )
        # Revoking a table privilege also drops column grants of that kind,
        # so stale column grants never survive a run.
        await conn.execute(
            text(f"GRANT {', '.join(privileges)} ON {table_ident} TO {ident}")
        )
        for privilege, columns in APP_COLUMN_PRIVILEGES.get(table, {}).items():
            assert privilege in TABLE_PRIVILEGES
            column_idents = [await _quote_ident(conn, c) for c in columns]
            await conn.execute(
                text(
                    f"GRANT {privilege} ({', '.join(column_idents)}) "
                    f"ON {table_ident} TO {ident}"
                )
            )
