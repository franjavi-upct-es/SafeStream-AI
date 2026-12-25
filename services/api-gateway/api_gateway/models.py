# services/api-gateway/api_gateway/models.py
"""Request and response bodies of the public API."""

from datetime import datetime
from typing import Annotated, Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from safestream_common.schemas import ModelRef
from safestream_db.audit import DecisionView, StoredReview
from safestream_vectors.store import SearchHit, StoredDecision

DecisionValue = Literal["allow", "review_required", "block"]
ReviewState = Literal["unreviewed", "escalated", "confirmed", "overturned"]


# -- search -------------------------------------------------------------------


class SearchResult(BaseModel):
    content_id: UUID
    similarity: float
    decision: StoredDecision
    category: str | None
    source: str
    content_type: str
    created_at: datetime
    policy_version: str | None


class SearchResponse(BaseModel):
    query: str
    model: ModelRef
    took_ms: float
    results: list[SearchResult]


def search_result(hit: SearchHit) -> SearchResult:
    return SearchResult(
        content_id=hit.content_id,
        similarity=hit.similarity,
        decision=hit.decision,
        category=hit.category,
        source=hit.source,
        content_type=hit.content_type,
        created_at=hit.created_at,
        policy_version=hit.policy_version,
    )


# -- decisions ----------------------------------------------------------------


class ContentOut(BaseModel):
    type: str
    source: str | None
    text: str | None
    # Same-origin URL of the image (needs the `read` scope), never the
    # storage reference.
    media_url: str | None
    occurred_at: datetime | None


class ReviewSummary(BaseModel):
    event_id: UUID
    action: str
    final_decision: str | None
    reviewer_role: str
    occurred_at: datetime


class DecisionOut(BaseModel):
    event_id: UUID
    content_id: UUID
    idempotency_key: str
    decision: DecisionValue
    effective_decision: DecisionValue
    reason: str
    category: str | None
    score: float | None
    scores: dict[str, float]
    thresholds: dict[str, float]
    semantic_match: dict[str, Any] | None
    policy_version: str
    model_versions: list[dict[str, str]]
    missing_workers: list[str]
    decided_at: datetime
    content: ContentOut
    review_state: ReviewState
    latest_review: ReviewSummary | None


def decision_out(view: DecisionView) -> DecisionOut:
    d = view.decision
    doc = d.to_document()
    return DecisionOut(
        event_id=d.event_id,
        content_id=d.content_id,
        idempotency_key=d.idempotency_key,
        decision=d.decision,
        effective_decision=view.effective_decision,  # type: ignore[arg-type]
        reason=d.reason,
        category=d.category,
        score=d.score,
        scores=dict(d.scores),
        thresholds=doc["thresholds"],
        semantic_match=doc.get("semantic_match"),
        policy_version=d.policy_version,
        model_versions=doc["model_versions"],
        missing_workers=list(d.missing_workers),
        decided_at=d.decided_at,
        content=ContentOut(
            type=view.content_type,
            source=view.source,
            text=view.text,
            media_url=(f"/v1/media/{d.event_id}" if view.media_ref else None),
            occurred_at=view.occurred_at,
        ),
        review_state=view.review_state,
        latest_review=(
            ReviewSummary(
                event_id=view.review.event_id,
                action=view.review.action,
                final_decision=view.review.final_decision,
                reviewer_role=view.review.reviewer_role,
                occurred_at=view.review.occurred_at,
            )
            if view.review is not None
            else None
        ),
    )


class QueuePage(BaseModel):
    items: list[DecisionOut]
    next_cursor: str | None


# -- reviews ------------------------------------------------------------------


class ReviewIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    decision_event_id: UUID
    action: Literal["confirm", "overturn", "escalate"]
    final_decision: Literal["allow", "block"] | None = None
    note: Annotated[str, Field(max_length=2000)] | None = None
    # The latest review the reviewer saw (`latest_review.event_id`), or null
    # if there was none: a review made on a stale view is refused (409).
    expected_review_id: UUID | None
    # Optional client-chosen id: retrying the same review is then idempotent.
    review_id: UUID | None = None


class ReviewOut(BaseModel):
    event_id: UUID
    decision_event_id: UUID
    previous_review_id: UUID | None
    action: str
    final_decision: str | None
    reviewer_id: str
    reviewer_role: str
    note: str | None
    occurred_at: datetime


def review_out(stored: StoredReview) -> ReviewOut:
    e = stored.event
    return ReviewOut(
        event_id=e.event_id,
        decision_event_id=e.decision_event_id,
        previous_review_id=stored.previous_review_id,
        action=e.action,
        final_decision=e.final_decision,
        reviewer_id=e.reviewer.id,
        reviewer_role=e.reviewer.role,
        note=e.note,
        occurred_at=e.occurred_at,
    )


class ReviewCreated(BaseModel):
    review: ReviewOut
    decision: DecisionOut


# -- ingestion ----------------------------------------------------------------


class IngestText(BaseModel):
    model_config = ConfigDict(extra="forbid")

    text: Annotated[str, Field(min_length=1)]
    # Re-moderate an existing item: same content_id, a higher version.
    content_id: UUID | None = None
    content_version: Annotated[int, Field(ge=1)] = 1
    metadata: dict[str, str | int | float | bool | None] | None = None


class Accepted(BaseModel):
    content_id: UUID
    idempotency_key: str
    event_id: UUID
    status_url: str


# -- identity and explanations ------------------------------------------------


class Me(BaseModel):
    id: UUID
    name: str
    scopes: list[str]
    role: str | None
    rate_limit_per_minute: int


class Span(BaseModel):
    start: int
    end: int
    weight: float


class ExplanationOut(BaseModel):
    decision_event_id: UUID
    model: ModelRef
    category: str
    score: float
    spans: list[Span]
    truncated: bool
