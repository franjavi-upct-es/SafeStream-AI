# shared/db/safestream_db/audit.py
"""Human review of decisions (ADR-0018).

* `ReviewRepository`   -- append-only reviews with linear history per decision
* `DecisionViews`      -- decisions joined with their content and latest
                          review: the triage queue and the decision lookup

Review state of a decision, from its latest review:

    unreviewed  no review yet
    escalated   latest review handed it to a supervisor
    confirmed   latest review upheld the verdict in force
    overturned  latest review replaced it (`final_decision`)

The verdict in force (`effective_decision`) is the `final_decision` of the
most recent overturn, else the machine decision. `decisions` itself never
changes.
"""

import base64
import binascii
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from sqlalchemy import RowMapping, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine

from safestream_common.schemas import AuditEvent, Decision, Reviewer
from safestream_db.decisions import row_to_decision
from safestream_db.tables import audit_reviews

ReviewState = Literal["unreviewed", "escalated", "confirmed", "overturned"]
REVIEW_STATES: tuple[ReviewState, ...] = (
    "unreviewed",
    "escalated",
    "confirmed",
    "overturned",
)
_STATE_OF_ACTION = {
    "escalate": "escalated",
    "confirm": "confirmed",
    "overturn": "overturned",
}


class ReviewConflict(Exception):
    """The decision was reviewed by someone else since the caller looked."""


class UnknownDecision(Exception):
    """No decision has that event id."""


@dataclass(frozen=True, slots=True)
class StoredReview:
    event: AuditEvent
    previous_review_id: UUID | None
    created_at: datetime


def review_to_row(
    review: AuditEvent, previous_review_id: UUID | None
) -> dict[str, Any]:
    return {
        "event_id": review.event_id,
        "content_id": review.content_id,
        "decision_event_id": review.decision_event_id,
        "previous_review_id": previous_review_id,
        "action": review.action,
        "final_decision": review.final_decision,
        "reviewer_id": review.reviewer.id,
        "reviewer_role": review.reviewer.role,
        "note": review.note,
        "occurred_at": review.occurred_at,
        "schema_version": review.schema_version,
    }


def row_to_review(row: RowMapping | dict[str, Any]) -> StoredReview:
    event = AuditEvent(
        event_id=row["event_id"],
        content_id=row["content_id"],
        decision_event_id=row["decision_event_id"],
        action=row["action"],
        final_decision=row["final_decision"],
        reviewer=Reviewer(id=row["reviewer_id"], role=row["reviewer_role"]),
        note=row["note"],
        occurred_at=row["occurred_at"],
    )
    return StoredReview(
        event=event,
        previous_review_id=row["previous_review_id"],
        created_at=row["created_at"],
    )


class ReviewRepository:
    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def add(
        self,
        review: AuditEvent,
        *,
        previous_review_id: UUID | None,
        before_commit: Callable[[], Awaitable[None]] | None = None,
    ) -> tuple[StoredReview, bool]:
        """Append a review that follows `previous_review_id` (None: the first).

        Returns the stored review and whether this call created it; a retry
        with the same `event_id` returns the original. Raises `ReviewConflict`
        if another review already follows that state, and `UnknownDecision`
        for an unknown decision. `before_commit` runs inside the transaction
        (the gateway publishes the audit event there), so a failed publish
        stores nothing.
        """
        existing = await self.get(review.event_id)
        if existing is not None:
            return existing, False
        try:
            async with self._engine.begin() as conn:
                row = (
                    (
                        await conn.execute(
                            audit_reviews.insert()
                            .values(**review_to_row(review, previous_review_id))
                            .returning(*audit_reviews.c)
                        )
                    )
                    .mappings()
                    .one()
                )
                if before_commit is not None:
                    await before_commit()
        except IntegrityError as exc:
            detail = str(exc.orig)
            if "pk_audit_reviews" in detail:
                again = await self.get(review.event_id)
                if again is not None:
                    return again, False
            if (
                "uq_audit_reviews_follows" in detail
                or "ix_audit_reviews_first_review" in detail
                or "fk_audit_reviews_previous_review_id" in detail
            ):
                raise ReviewConflict(
                    "the decision was reviewed by someone else; reload it"
                ) from exc
            if "fk_audit_reviews_decision_event_id" in detail:
                raise UnknownDecision(str(review.decision_event_id)) from exc
            raise
        return row_to_review(row), True

    async def get(self, event_id: UUID) -> StoredReview | None:
        query = select(audit_reviews).where(
            audit_reviews.c.event_id == event_id
        )
        async with self._engine.connect() as conn:
            row = (await conn.execute(query)).mappings().first()
        return row_to_review(row) if row is not None else None

    async def history(self, decision_event_id: UUID) -> list[StoredReview]:
        query = (
            select(audit_reviews)
            .where(audit_reviews.c.decision_event_id == decision_event_id)
            .order_by(audit_reviews.c.created_at, audit_reviews.c.event_id)
        )
        async with self._engine.connect() as conn:
            rows = (await conn.execute(query)).mappings().all()
        return [row_to_review(r) for r in rows]


@dataclass(frozen=True, slots=True)
class ReviewOutcome:
    action: str
    final_decision: str | None


class ReviewOutcomes:
    """What was decided about a decision, not by whom or with which words:
    embedding-worker's role cannot read `reviewer_id` or `note`."""

    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def of(self, decision_event_id: UUID) -> list[ReviewOutcome]:
        """Oldest first, the order they must be applied in."""
        query = (
            select(audit_reviews.c.action, audit_reviews.c.final_decision)
            .where(audit_reviews.c.decision_event_id == decision_event_id)
            .order_by(audit_reviews.c.created_at, audit_reviews.c.event_id)
        )
        async with self._engine.connect() as conn:
            return [ReviewOutcome(*row) for row in await conn.execute(query)]


# -- read models --------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class LatestReview:
    event_id: UUID
    action: str
    final_decision: str | None
    reviewer_role: str
    occurred_at: datetime


@dataclass(frozen=True, slots=True)
class DecisionView:
    decision: Decision
    content_type: str
    source: str | None
    text: str | None
    media_ref: str | None
    occurred_at: datetime | None
    review: LatestReview | None
    effective_decision: str

    @property
    def review_state(self) -> ReviewState:
        if self.review is None:
            return "unreviewed"
        return _STATE_OF_ACTION[self.review.action]  # type: ignore[return-value]


@dataclass(frozen=True, slots=True)
class QueueFilter:
    decisions: Sequence[str] = ()
    states: Sequence[ReviewState] = ()
    content_type: str | None = None
    oldest_first: bool = True
    limit: int = 50
    after: tuple[datetime, UUID] | None = None


@dataclass(frozen=True, slots=True)
class Page:
    items: list[DecisionView]
    next_cursor: tuple[datetime, UUID] | None = field(default=None)


def encode_cursor(cursor: tuple[datetime, UUID]) -> str:
    raw = f"{cursor[0].isoformat()}|{cursor[1]}".encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(value: str) -> tuple[datetime, UUID]:
    """Raises ValueError for anything that is not a cursor we issued."""
    try:
        padded = value + "=" * (-len(value) % 4)
        when, _, ident = (
            base64.urlsafe_b64decode(padded).decode().partition("|")
        )
        decoded = (datetime.fromisoformat(when), UUID(ident))
    except (binascii.Error, UnicodeDecodeError, ValueError) as exc:
        raise ValueError("invalid cursor") from exc
    if decoded[0].tzinfo is None:
        raise ValueError("invalid cursor")
    return decoded


# No verdict before this can still have its content. Verdicts are kept for
# ever, so without this bound the queue would walk through all the expired
# ones first, and take longer every month. LEAST ignores the NULL of an empty
# table.
OLDEST_JUDGEABLE = """(
    SELECT LEAST(now(), min(stored_at)) - interval '1 day' FROM content_events
)"""

_VIEW = """
SELECT d.*,
       COALESCE(c.content_type,
                CASE WHEN d.model_versions @> '[{"worker": "cv"}]'
                       OR d.missing_workers ? 'cv'
                     THEN 'image' ELSE 'text' END) AS view_content_type,
       c.source       AS view_source,
       c.text         AS view_text,
       c.media_ref    AS view_media_ref,
       c.occurred_at  AS view_occurred_at,
       r.event_id     AS review_event_id,
       r.action       AS review_action,
       r.final_decision AS review_final_decision,
       r.reviewer_role  AS review_reviewer_role,
       r.occurred_at  AS review_occurred_at,
       COALESCE(o.final_decision, d.decision) AS effective_decision,
       CASE WHEN r.action IS NULL THEN 'unreviewed'
            WHEN r.action = 'escalate' THEN 'escalated'
            WHEN r.action = 'confirm' THEN 'confirmed'
            ELSE 'overturned' END AS review_state
FROM decisions d
LEFT JOIN content_events c ON c.idempotency_key = d.idempotency_key
LEFT JOIN LATERAL (
    SELECT * FROM audit_reviews a
    WHERE a.decision_event_id = d.event_id
    ORDER BY a.created_at DESC, a.event_id DESC LIMIT 1
) r ON true
LEFT JOIN LATERAL (
    SELECT a.final_decision FROM audit_reviews a
    WHERE a.decision_event_id = d.event_id AND a.action = 'overturn'
    ORDER BY a.created_at DESC, a.event_id DESC LIMIT 1
) o ON true
"""


def _view(row: RowMapping) -> DecisionView:
    review = None
    if row["review_event_id"] is not None:
        review = LatestReview(
            event_id=row["review_event_id"],
            action=row["review_action"],
            final_decision=row["review_final_decision"],
            reviewer_role=row["review_reviewer_role"],
            occurred_at=row["review_occurred_at"],
        )
    return DecisionView(
        decision=row_to_decision(row),
        content_type=row["view_content_type"],
        source=row["view_source"],
        text=row["view_text"],
        media_ref=row["view_media_ref"],
        occurred_at=row["view_occurred_at"],
        review=review,
        effective_decision=row["effective_decision"],
    )


class DecisionViews:
    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def latest_for_content(self, content_id: UUID) -> DecisionView | None:
        """The decision of the newest decided revision of a content item."""
        query = text(
            f"{_VIEW} WHERE d.content_id = :content_id"
            " ORDER BY d.decided_at DESC, d.event_id DESC LIMIT 1"
        )
        async with self._engine.connect() as conn:
            row = (
                (await conn.execute(query, {"content_id": content_id}))
                .mappings()
                .first()
            )
        return _view(row) if row is not None else None

    async def by_event_id(self, event_id: UUID) -> DecisionView | None:
        query = text(f"{_VIEW} WHERE d.event_id = :event_id")
        async with self._engine.connect() as conn:
            row = (
                (await conn.execute(query, {"event_id": event_id}))
                .mappings()
                .first()
            )
        return _view(row) if row is not None else None

    async def queue(self, spec: QueueFilter) -> Page:
        """Keyset-paginated decisions, filtered by verdict and review state."""
        # Once retention removed the content there is nothing left to judge.
        # The day of grace covers a verdict that is stored before its
        # content event.
        where: list[str] = [
            "(view_source IS NOT NULL"
            " OR d.created_at > now() - interval '1 day')",
            f"d.decided_at >= {OLDEST_JUDGEABLE}",
        ]
        params: dict[str, Any] = {"limit": spec.limit + 1}
        if spec.decisions:
            where.append("d.decision = ANY(:decisions)")
            params["decisions"] = list(spec.decisions)
        if spec.content_type is not None:
            where.append("view_content_type = :content_type")
            params["content_type"] = spec.content_type
        if spec.states:
            where.append("review_state = ANY(:states)")
            params["states"] = list(spec.states)
        op, order = (">", "ASC") if spec.oldest_first else ("<", "DESC")
        if spec.after is not None:
            where.append(
                f"(d.decided_at, d.event_id) {op} (:after_at, :after_id)"
            )
            params["after_at"], params["after_id"] = spec.after
        # Filters on computed columns need the view as a CTE (PostgreSQL
        # inlines it, so the filters still reach the indexes).
        query = text(
            f"WITH v AS ({_VIEW}) SELECT * FROM v AS d"
            + (f" WHERE {' AND '.join(where)}" if where else "")
            + f" ORDER BY d.decided_at {order}, d.event_id {order}"
            " LIMIT :limit"
        )
        async with self._engine.connect() as conn:
            rows = (await conn.execute(query, params)).mappings().all()
        items = [_view(r) for r in rows[: spec.limit]]
        next_cursor = None
        if len(rows) > spec.limit and items:
            last = items[-1].decision
            next_cursor = (last.decided_at, last.event_id)
        return Page(items=items, next_cursor=next_cursor)
