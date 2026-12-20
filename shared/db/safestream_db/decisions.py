# shared/db/safestream_db/decisions.py
"""Repositories for the decision engine (ADR-0015).

* `PolicyRepository`   -- register / read applied policies (insert-only)
* `DecisionRepository` -- verdicts, one per content revision (insert-only)
* `PendingRepository`  -- the join's working state, with timeout leases
"""

import json
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import RowMapping, delete, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncEngine

from safestream_common.schemas import ContentType, Decision
from safestream_db.tables import decisions, pending_decisions, policy_versions

# -- policies -----------------------------------------------------------------


class PolicyConflict(Exception):
    """A policy version is already registered with different content."""


@dataclass(frozen=True, slots=True)
class RegisteredPolicy:
    version: str
    content_sha256: str
    policy: dict[str, Any]
    registered_at: datetime


class PolicyRepository:
    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def register(
        self, version: str, content_sha256: str, policy: dict[str, Any]
    ) -> tuple[RegisteredPolicy, bool]:
        """Record a policy; returns it and whether this call created it.

        Raises `PolicyConflict` if the version exists with another hash: a
        policy must never change without a new version.
        """
        statement = (
            insert(policy_versions)
            .values(
                version=version, content_sha256=content_sha256, policy=policy
            )
            .on_conflict_do_nothing(index_elements=["version"])
            .returning(policy_versions.c.version)
        )
        async with self._engine.begin() as conn:
            created = (await conn.execute(statement)).first() is not None
        stored = await self.get(version)
        assert stored is not None
        if stored.content_sha256 != content_sha256:
            raise PolicyConflict(
                f"policy {version!r} is registered with sha256 "
                f"{stored.content_sha256}, but the loaded file hashes to "
                f"{content_sha256}; bump `version` when changing a policy"
            )
        return stored, created

    async def get(self, version: str) -> RegisteredPolicy | None:
        query = select(policy_versions).where(
            policy_versions.c.version == version
        )
        async with self._engine.connect() as conn:
            row = (await conn.execute(query)).mappings().first()
        if row is None:
            return None
        return RegisteredPolicy(
            version=row["version"],
            content_sha256=row["content_sha256"],
            policy=row["policy"],
            registered_at=row["registered_at"],
        )


# -- decisions ----------------------------------------------------------------


def decision_to_row(decision: Decision) -> dict[str, Any]:
    doc = decision.to_document()
    return {
        "event_id": decision.event_id,
        "content_id": decision.content_id,
        "idempotency_key": decision.idempotency_key,
        "decision": decision.decision,
        "reason": decision.reason,
        "category": decision.category,
        "score": decision.score,
        "scores": doc["scores"],
        "semantic_match": doc.get("semantic_match"),
        "thresholds": doc["thresholds"],
        "policy_version": decision.policy_version,
        "model_versions": doc["model_versions"],
        "missing_workers": doc["missing_workers"],
        "decided_at": decision.decided_at,
        "schema_version": decision.schema_version,
    }


def row_to_decision(row: RowMapping | dict[str, Any]) -> Decision:
    doc: dict[str, Any] = {
        "event_id": str(row["event_id"]),
        "content_id": str(row["content_id"]),
        "idempotency_key": row["idempotency_key"],
        "decision": row["decision"],
        "reason": row["reason"],
        "scores": row["scores"],
        "thresholds": row["thresholds"],
        "policy_version": row["policy_version"],
        "model_versions": row["model_versions"],
        "missing_workers": row["missing_workers"],
        "decided_at": row["decided_at"].isoformat(),
        "schema_version": row["schema_version"],
    }
    for optional in ("category", "score", "semantic_match"):
        if row[optional] is not None:
            doc[optional] = row[optional]
    # Strict models coerce strings to UUIDs/datetimes in JSON mode only.
    return Decision.model_validate_json(json.dumps(doc))


class DecisionRepository:
    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def find(self, idempotency_key: str) -> Decision | None:
        query = select(decisions).where(
            decisions.c.idempotency_key == idempotency_key
        )
        async with self._engine.connect() as conn:
            row = (await conn.execute(query)).mappings().first()
        return row_to_decision(row) if row is not None else None

    async def save(self, decision: Decision) -> tuple[Decision, bool]:
        """Insert unless the content revision is decided; returns the
        stored one."""
        statement = (
            insert(decisions)
            .values(**decision_to_row(decision))
            .on_conflict_do_nothing(constraint="uq_decisions_idempotency_key")
            .returning(decisions.c.event_id)
        )
        async with self._engine.begin() as conn:
            inserted = (await conn.execute(statement)).first()
        if inserted is not None:
            return decision, True
        existing = await self.find(decision.idempotency_key)
        if (
            existing is None
        ):  # pragma: no cover - the conflicting row cannot vanish
            raise RuntimeError("conflicting decisions row disappeared")
        return existing, False

    async def recent(self, limit: int = 100) -> list[Decision]:
        query = (
            select(decisions)
            .order_by(decisions.c.decided_at.desc())
            .limit(limit)
        )
        async with self._engine.connect() as conn:
            rows = (await conn.execute(query)).mappings().all()
        return [row_to_decision(row) for row in rows]


# -- pending ------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class PendingItem:
    idempotency_key: str
    content_id: UUID
    content_type: ContentType
    first_seen_at: datetime
    deadline_at: datetime


def _pending(row: RowMapping) -> PendingItem:
    return PendingItem(
        idempotency_key=row["idempotency_key"],
        content_id=row["content_id"],
        content_type=row["content_type"],
        first_seen_at=row["first_seen_at"],
        deadline_at=row["deadline_at"],
    )


# Claim expired rows atomically: other replicas skip the locked rows, and
# pushing the deadline forward is the lease; if the claimer dies, the row
# expires again and someone else decides it.
_CLAIM_EXPIRED = text(
    """
    UPDATE pending_decisions
       SET deadline_at = now() + make_interval(secs => :lease_s)
     WHERE idempotency_key IN (
           SELECT idempotency_key
             FROM pending_decisions
            WHERE deadline_at <= now()
            ORDER BY deadline_at
            LIMIT :limit
              FOR UPDATE SKIP LOCKED)
    RETURNING (
        idempotency_key, content_id, content_type, first_seen_at, deadline_at
    )
    """
)


class PendingRepository:
    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def track(
        self,
        idempotency_key: str,
        content_id: UUID,
        content_type: ContentType,
        timeout: timedelta,
    ) -> PendingItem:
        """Start waiting for a content revision (no-op if already waiting)."""
        statement = (
            insert(pending_decisions)
            .values(
                idempotency_key=idempotency_key,
                content_id=content_id,
                content_type=content_type,
                deadline_at=text(
                    "now() + make_interval(secs => :timeout_s)"
                ).bindparams(timeout_s=timeout.total_seconds()),
            )
            .on_conflict_do_nothing(index_elements=["idempotency_key"])
        )
        async with self._engine.begin() as conn:
            await conn.execute(statement)
            row = (
                (
                    await conn.execute(
                        select(pending_decisions).where(
                            pending_decisions.c.idempotency_key
                            == idempotency_key
                        )
                    )
                )
                .mappings()
                .one()
            )
        return _pending(row)

    async def get(self, idempotency_key: str) -> PendingItem | None:
        query = select(pending_decisions).where(
            pending_decisions.c.idempotency_key == idempotency_key
        )
        async with self._engine.connect() as conn:
            row = (await conn.execute(query)).mappings().first()
        return _pending(row) if row is not None else None

    async def remove(self, idempotency_key: str) -> None:
        async with self._engine.begin() as conn:
            await conn.execute(
                delete(pending_decisions).where(
                    pending_decisions.c.idempotency_key == idempotency_key
                )
            )

    async def claim_expired(
        self, *, limit: int, lease: timedelta
    ) -> list[PendingItem]:
        async with self._engine.begin() as conn:
            rows = (
                (
                    await conn.execute(
                        _CLAIM_EXPIRED,
                        {"limit": limit, "lease_s": lease.total_seconds()},
                    )
                )
                .mappings()
                .all()
            )
        return [_pending(row) for row in rows]

    async def count(self) -> int:
        async with self._engine.connect() as conn:
            value = await conn.scalar(
                text("SELECT count(*) FROM pending_decisions")
            )
        return int(value or 0)
