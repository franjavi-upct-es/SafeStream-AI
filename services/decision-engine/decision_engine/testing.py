# services/decision-engine/decision_engine/testing.py
"""In-memory stores for unit tests of the decision engine (never used at runtime).

They follow the semantics of the PostgreSQL repositories in
safestream_db.decisions: `save` is first-writer-wins per idempotency key,
`track` is a no-op for a known key and `claim_expired` moves the deadline
forward as a lease.
"""

from collections.abc import Callable
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from safestream_common.schemas import (
    ContentEvent,
    ContentType,
    Decision,
    ModelResult,
    Worker,
    utcnow,
)
from safestream_db.content import StoredContent, content_to_row, row_to_content
from safestream_db.decisions import PendingItem, PolicyConflict


class ManualClock:
    def __init__(self, start: datetime | None = None) -> None:
        self.now = start or utcnow()

    def __call__(self) -> datetime:
        return self.now

    def advance(self, delta: timedelta) -> None:
        self.now += delta


class InMemoryDecisionStore:
    def __init__(self) -> None:
        self.rows: dict[str, Decision] = {}
        self.fail_save = 0

    async def find(self, idempotency_key: str) -> Decision | None:
        return self.rows.get(idempotency_key)

    async def save(self, decision: Decision) -> tuple[Decision, bool]:
        if self.fail_save > 0:
            self.fail_save -= 1
            raise ConnectionError("database unavailable")
        existing = self.rows.get(decision.idempotency_key)
        if existing is not None:
            return existing, False
        self.rows[decision.idempotency_key] = decision
        return decision, True


class InMemoryPendingStore:
    def __init__(self, clock: Callable[[], datetime]) -> None:
        self.rows: dict[str, PendingItem] = {}
        self._clock = clock

    async def track(
        self,
        idempotency_key: str,
        content_id: UUID,
        content_type: ContentType,
        timeout: timedelta,
    ) -> PendingItem:
        if idempotency_key not in self.rows:
            now = self._clock()
            self.rows[idempotency_key] = PendingItem(
                idempotency_key=idempotency_key,
                content_id=content_id,
                content_type=content_type,
                first_seen_at=now,
                deadline_at=now + timeout,
            )
        return self.rows[idempotency_key]

    async def remove(self, idempotency_key: str) -> None:
        self.rows.pop(idempotency_key, None)

    async def claim_expired(
        self, *, limit: int, lease: timedelta
    ) -> list[PendingItem]:
        now = self._clock()
        expired = sorted(
            (i for i in self.rows.values() if i.deadline_at <= now),
            key=lambda i: i.deadline_at,
        )[:limit]
        for item in expired:
            self.rows[item.idempotency_key] = PendingItem(
                idempotency_key=item.idempotency_key,
                content_id=item.content_id,
                content_type=item.content_type,
                first_seen_at=item.first_seen_at,
                deadline_at=now + lease,
            )
        return expired


class InMemoryResultLookup:
    def __init__(self) -> None:
        self.rows: dict[str, dict[Worker, ModelResult]] = {}

    def add(self, result: ModelResult) -> None:
        self.rows.setdefault(result.idempotency_key, {})[result.worker] = (
            result
        )

    async def find_all(
        self, idempotency_key: str
    ) -> dict[Worker, ModelResult]:
        return dict(self.rows.get(idempotency_key, {}))


class InMemoryPolicyRegistry:
    def __init__(self) -> None:
        self.rows: dict[str, tuple[str, dict[str, Any]]] = {}

    async def register(
        self, version: str, content_sha256: str, policy: dict[str, Any]
    ) -> tuple[Any, bool]:
        existing = self.rows.get(version)
        if existing is not None:
            if existing[0] != content_sha256:
                raise PolicyConflict(
                    f"policy {version} is registered with different content;"
                    " bump `version`"
                )
            return existing, False
        self.rows[version] = (content_sha256, policy)
        return self.rows[version], True


class InMemoryContentStore:
    def __init__(self) -> None:
        self.rows: dict[str, StoredContent] = {}

    async def save(self, event: ContentEvent) -> bool:
        if event.idempotency_key in self.rows:
            return False
        self.rows[event.idempotency_key] = row_to_content(
            content_to_row(event)
        )
        return True

    async def get(self, idempotency_key: str) -> StoredContent | None:
        return self.rows.get(idempotency_key)
