# shared/db/safestream_db/roles.py
"""One least-privilege PostgreSQL role per service (ADR-0022).

Services never connect as the database owner, and never as each other. Each
role may touch only the tables in its row below, so the rules of the
architecture hold even if a service is compromised or has a bug:

* only decision-engine can write `decisions` (rule 4);
* only api-gateway can write reviews and API clients;
* only mlops-worker can read ground truth, and it cannot read content text;
* nobody can update or delete results, verdicts, content or reviews. The
  exceptions are the engine's working table (`pending_decisions`) and
  revoking an API client (`api_clients.revoked_at`).

`safestream-db migrate` converges the roles on every run: a privilege removed
here is revoked from the database.
"""

from dataclasses import dataclass, field

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

READ = ("SELECT",)
APPEND = ("SELECT", "INSERT")
WORK = ("SELECT", "INSERT", "UPDATE", "DELETE")


@dataclass(frozen=True, slots=True)
class Grants:
    tables: dict[str, tuple[str, ...]]
    # table -> {privilege: columns}, for access narrower than the table
    columns: dict[str, dict[str, tuple[str, ...]]] = field(default_factory=dict)
    functions: tuple[str, ...] = ()


# service -> what its role may do. The role is `safestream_<service>`.
SERVICE_GRANTS: dict[str, Grants] = {
    "nlp_worker": Grants({"model_results": APPEND, "model_versions": APPEND}),
    "cv_worker": Grants({"model_results": APPEND, "model_versions": APPEND}),
    "embedding_worker": Grants(
        {
            "model_results": APPEND,
            "model_versions": APPEND,
            "decisions": READ,
        },
        # Outcomes only: not who reviewed, nor what they wrote.
        columns={
            "audit_reviews": {
                "SELECT": (
                    "event_id",
                    "decision_event_id",
                    "action",
                    "final_decision",
                    "created_at",
                )
            }
        },
    ),
    "decision_engine": Grants(
        {
            "model_results": READ,
            "policy_versions": APPEND,
            "decisions": APPEND,
            "pending_decisions": WORK,
            "content_events": APPEND,
        }
    ),
    "api_gateway": Grants(
        {
            "model_results": READ,
            "model_versions": READ,
            "model_reports": READ,
            "decisions": READ,
            "content_events": READ,
            "audit_reviews": APPEND,
            "api_clients": APPEND,
        },
        columns={"api_clients": {"UPDATE": ("revoked_at",)}},
    ),
    "mlops_worker": Grants(
        {
            "ground_truth": APPEND,
            "drift_baselines": APPEND,
            "model_reports": APPEND,
            "model_results": READ,
            "model_versions": READ,
            "decisions": READ,
            "policy_versions": READ,
            "retention_runs": READ,
        },
        # Not `text` or `media_ref`: monitoring needs no content.
        columns={
            "content_events": {
                "SELECT": ("idempotency_key", "content_type", "text_length")
            }
        },
        functions=("purge_expired()",),
    ),
}
# The single role Phases 2-4 shared. Existing databases still have it.
LEGACY_ROLE = "safestream_app"


def role_name(service: str) -> str:
    return f"safestream_{service}"


async def _quote_ident(conn: AsyncConnection, name: str) -> str:
    quoted = await conn.scalar(
        text("SELECT quote_ident(:name)"), {"name": name}
    )
    return str(quoted)


async def _role_exists(conn: AsyncConnection, name: str) -> bool:
    return bool(
        await conn.scalar(
            text("SELECT 1 FROM pg_roles WHERE rolname = :name"),
            {"name": name},
        )
    )


async def ensure_role(conn: AsyncConnection, name: str, password: str) -> bool:
    """Create or update a login role. Returns True when it was created.

    Role DDL cannot take bind parameters, so identifiers and the password are
    quoted by the server (`quote_ident` / `quote_literal`), never by string
    formatting of user input.
    """
    ident = await _quote_ident(conn, name)
    secret = await conn.scalar(
        text("SELECT quote_literal(:pw)"), {"pw": password}
    )
    if await _role_exists(conn, name):
        await conn.execute(
            text(f"ALTER ROLE {ident} WITH LOGIN PASSWORD {secret}")
        )
        return False
    await conn.execute(
        text(
            f"CREATE ROLE {ident} WITH LOGIN NOSUPERUSER NOCREATEDB "
            f"NOCREATEROLE NOREPLICATION PASSWORD {secret}"
        )
    )
    return True


async def grant(
    conn: AsyncConnection, name: str, grants: Grants, database: str
) -> None:
    """Make the role's privileges exactly `grants`."""
    ident = await _quote_ident(conn, name)
    db_ident = await _quote_ident(conn, database)
    await _revoke_everything(conn, ident)
    await conn.execute(text(f"GRANT CONNECT ON DATABASE {db_ident} TO {ident}"))
    await conn.execute(text(f"GRANT USAGE ON SCHEMA public TO {ident}"))
    for table, privileges in grants.tables.items():
        await conn.execute(
            text(
                f"GRANT {', '.join(privileges)} ON "
                f"{await _quote_ident(conn, table)} TO {ident}"
            )
        )
    for table, by_privilege in grants.columns.items():
        for privilege, columns in by_privilege.items():
            idents = [await _quote_ident(conn, c) for c in columns]
            await conn.execute(
                text(
                    f"GRANT {privilege} ({', '.join(idents)}) ON "
                    f"{await _quote_ident(conn, table)} TO {ident}"
                )
            )
    for function in grants.functions:
        await conn.execute(
            text(f"GRANT EXECUTE ON FUNCTION {function} TO {ident}")
        )


async def _revoke_everything(conn: AsyncConnection, ident: str) -> None:
    # Revoking a table privilege also drops column grants of that kind. All of
    # it happens in the migration's transaction, so a running service never
    # sees the gap.
    for kind in ("TABLES", "SEQUENCES", "FUNCTIONS"):
        await conn.execute(
            text(f"REVOKE ALL ON ALL {kind} IN SCHEMA public FROM {ident}")
        )


async def retire_legacy_role(conn: AsyncConnection) -> bool:
    """Lock out the role every service used to share, when it exists."""
    if not await _role_exists(conn, LEGACY_ROLE):
        return False
    ident = await _quote_ident(conn, LEGACY_ROLE)
    await _revoke_everything(conn, ident)
    await conn.execute(text(f"ALTER ROLE {ident} WITH NOLOGIN"))
    return True
