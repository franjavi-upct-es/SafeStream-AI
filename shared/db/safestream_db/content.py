# shared/db/safestream_db/content.py
"""The `content_events` store: what was moderated, for auditors (ADR-0018).

Insert-only and idempotent per content revision (`idempotency_key`).
"""

from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import RowMapping, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncEngine

from safestream_common.schemas import ContentEvent
from safestream_db.tables import content_events


@dataclass(frozen=True, slots=True)
class StoredContent:
    idempotency_key: str
    event_id: UUID
    content_id: UUID
    content_type: str
    source: str
    text: str | None
    media_ref: str | None
    metadata: dict[str, Any]
    occurred_at: datetime


def content_to_row(event: ContentEvent) -> dict[str, Any]:
    return {
        "idempotency_key": event.idempotency_key,
        "event_id": event.event_id,
        "content_id": event.content_id,
        "content_type": event.content_type,
        "source": event.source,
        "text": event.payload.text,
        "media_ref": event.payload.media_ref,
        "metadata": event.to_document()["payload"].get("metadata", {}),
        "occurred_at": event.occurred_at,
    }


def row_to_content(row: RowMapping | dict[str, Any]) -> StoredContent:
    return StoredContent(
        idempotency_key=row["idempotency_key"],
        event_id=row["event_id"],
        content_id=row["content_id"],
        content_type=row["content_type"],
        source=row["source"],
        text=row.get("text"),
        media_ref=row.get("media_ref"),
        metadata=row.get("metadata", {}),
        occurred_at=row["occurred_at"],
    )


class ContentRepository:
    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def save(self, event: ContentEvent) -> bool:
        """Store a content revision; returns whether this call stored it."""
        statement = (
            insert(content_events)
            .values(**content_to_row(event))
            .on_conflict_do_nothing(index_elements=["idempotency_key"])
            .returning(content_events.c.idempotency_key)
        )
        async with self._engine.begin() as conn:
            return (await conn.execute(statement)).first() is not None

    async def get(self, idempotency_key: str) -> StoredContent | None:
        query = select(content_events).where(
            content_events.c.idempotency_key == idempotency_key
        )
        async with self._engine.begin() as conn:
            row = (await conn.execute(query)).mappings().first()
        return row_to_content(row) if row is not None else None
