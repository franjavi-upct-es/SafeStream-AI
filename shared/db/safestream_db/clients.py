# shared/db/safestream_db/clients.py
"""`api_clients`: who may call the gateway, with which scopes and limits.

Keys are never stored, only their SHA-256 (ADR-0017). Rows are created once
and can only be revoked afterwards.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import RowMapping, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine

from safestream_common.schemas import utcnow
from safestream_db.tables import api_clients


class ClientExists(Exception):
    """A client with that name (or key) already exists."""


@dataclass(frozen=True, slots=True)
class ApiClientRecord:
    id: UUID
    name: str
    key_sha256: str
    scopes: frozenset[str]
    role: str | None
    rate_limit_per_minute: int
    created_at: datetime
    expires_at: datetime | None
    revoked_at: datetime | None

    def active(self, now: datetime) -> bool:
        if self.revoked_at is not None and self.revoked_at <= now:
            return False
        return self.expires_at is None or self.expires_at > now


def row_to_client(row: RowMapping | dict[str, Any]) -> ApiClientRecord:
    return ApiClientRecord(
        id=row["id"],
        name=row["name"],
        key_sha256=row["key_sha256"],
        scopes=frozenset(row["scopes"]),
        role=row["role"],
        rate_limit_per_minute=row["rate_limit_per_minute"],
        created_at=row["created_at"],
        expires_at=row["expires_at"],
        revoked_at=row["revoked_at"],
    )


class ApiClientRepository:
    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def create(
        self,
        *,
        name: str,
        key_sha256: str,
        scopes: frozenset[str] | set[str],
        role: str | None,
        rate_limit_per_minute: int,
        expires_at: datetime | None = None,
    ) -> ApiClientRecord:
        statement = (
            api_clients.insert()
            .values(
                id=uuid4(),
                name=name,
                key_sha256=key_sha256,
                scopes=sorted(scopes),
                role=role,
                rate_limit_per_minute=rate_limit_per_minute,
                expires_at=expires_at,
            )
            .returning(*api_clients.c)
        )
        try:
            async with self._engine.begin() as conn:
                row = (await conn.execute(statement)).mappings().one()
        except IntegrityError as exc:
            if "uq_api_clients" in str(exc.orig):
                raise ClientExists(f"client {name!r} already exists") from exc
            raise
        return row_to_client(row)

    async def find_by_hash(self, key_sha256: str) -> ApiClientRecord | None:
        query = select(api_clients).where(
            api_clients.c.key_sha256 == key_sha256
        )
        async with self._engine.begin() as conn:
            row = (await conn.execute(query)).mappings().first()
        return row_to_client(row) if row is not None else None

    async def list(self) -> list[ApiClientRecord]:
        query = select(api_clients).order_by(api_clients.c.name)
        async with self._engine.begin() as conn:
            rows = (await conn.execute(query)).mappings().all()
        return [row_to_client(r) for r in rows]

    async def revoke(self, name: str) -> bool:
        """Revoke a client now; returns False if unknown or already revoked."""
        statement = (
            update(api_clients)
            .where(
                api_clients.c.name == name, api_clients.c.revoked_at.is_(None)
            )
            .values(revoked_at=utcnow())
            .returning(api_clients.c.id)
        )
        async with self._engine.begin() as conn:
            return (await conn.execute(statement)).first() is not None
