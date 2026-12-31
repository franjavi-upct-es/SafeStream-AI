# shared/vectors/tests/test_vector_store.py
"""VectorStore against qdrant-client's in-process local mode (no server)."""

import math
from collections.abc import AsyncIterator
from datetime import timedelta
from uuid import UUID, uuid4

import pytest
from pydantic import SecretStr
from qdrant_client import AsyncQdrantClient

from safestream_common.config import QdrantSettings
from safestream_common.schemas import (
    AuditEvent,
    ContentEvent,
    Decision,
    Reviewer,
    Thresholds,
    utcnow,
)
from safestream_vectors.store import (
    CollectionMismatch,
    SearchHit,
    VectorStore,
    create_client,
)

# Local mode ignores payload indexes and says so; the server honours them.
pytestmark = pytest.mark.filterwarnings(
    "ignore:Payload indexes have no effect:UserWarning"
)

DIM = 4
MODEL = "mini-1"


def unit(*xs: float) -> list[float]:
    norm = math.sqrt(sum(x * x for x in xs))
    return [x / norm for x in xs]


@pytest.fixture
async def store() -> AsyncIterator[VectorStore]:
    client = AsyncQdrantClient(location=":memory:")
    vectors = VectorStore(client, "test_embeddings")
    assert await vectors.ensure_collection(DIM) is True
    yield vectors
    await vectors.close()


def text(source: str = "api") -> ContentEvent:
    return ContentEvent.new_text("not stored in qdrant", source=source)


def verdict(
    event: ContentEvent,
    decision: str,
    category: str | None = "threat",
    *,
    key: str | None = None,
) -> Decision:
    return Decision(
        event_id=uuid4(),
        content_id=event.content_id,
        idempotency_key=key or event.idempotency_key,
        decision=decision,  # type: ignore[arg-type]
        reason="threshold",
        category=category,
        score=0.9 if category else None,
        scores={category: 0.9} if category else {},
        thresholds=Thresholds(review=0.35, block=0.75),
        policy_version="p-1",
        model_versions=[],
        missing_workers=[],
        decided_at=utcnow(),
    )


async def test_ensure_collection_is_idempotent_and_checks_the_dimension(
    store: VectorStore,
) -> None:
    assert await store.ensure_collection(DIM) is False
    with pytest.raises(CollectionMismatch, match="size=8"):
        await store.ensure_collection(8)
    assert await store.ping() is True


async def test_points_start_pending_and_take_the_decision(
    store: VectorStore,
) -> None:
    event = text()
    await store.upsert(
        event, unit(1, 0, 0, 0), model_version=MODEL, decision=None
    )
    [hit] = await store.search(unit(1, 0, 0, 0), model_version=MODEL, limit=5)
    assert hit.content_id == event.content_id
    assert hit.decision == "pending" and hit.category is None
    assert hit.similarity == pytest.approx(1.0)
    assert hit.source == "api" and hit.content_type == "text"
    assert hit.created_at == event.occurred_at

    await store.set_decision(verdict(event, "block"))
    [hit] = await store.search(unit(1, 0, 0, 0), model_version=MODEL, limit=5)
    assert (hit.decision, hit.category, hit.policy_version) == (
        "block",
        "threat",
        "p-1",
    )


async def test_a_decision_for_another_revision_does_not_touch_the_point(
    store: VectorStore,
) -> None:
    event = text()
    await store.upsert(
        event, unit(1, 0, 0, 0), model_version=MODEL, decision=None
    )
    await store.set_decision(
        verdict(event, "block", key=f"{event.content_id}:9")
    )
    # And a decision for a point that does not exist is a no-op.
    await store.set_decision(verdict(text(), "block"))
    [hit] = await store.search(unit(1, 0, 0, 0), model_version=MODEL, limit=5)
    assert hit.decision == "pending"


async def test_neighbours_are_sanctioned_similar_categorised_and_not_self(
    store: VectorStore,
) -> None:
    query = unit(1, 0.05, 0, 0)
    blocked, reviewed, allowed, pending, uncategorised, far, me = (
        text() for _ in range(7)
    )
    rows = [
        (blocked, unit(1, 0.1, 0, 0), verdict(blocked, "block")),
        (
            reviewed,
            unit(1, 0.2, 0, 0),
            verdict(reviewed, "review_required", "insult"),
        ),
        (allowed, unit(1, 0.05, 0, 0), verdict(allowed, "allow", None)),
        (pending, unit(1, 0.05, 0, 0), None),
        (
            uncategorised,
            unit(1, 0.05, 0, 0),
            verdict(uncategorised, "review_required", None),
        ),
        (far, unit(0, 1, 0, 0), verdict(far, "block")),
        (me, query, verdict(me, "block")),
    ]
    for event, vector, decision in rows:
        await store.upsert(
            event, vector, model_version=MODEL, decision=decision
        )

    found = await store.neighbours(
        query,
        exclude=me.content_id,
        model_version=MODEL,
        limit=5,
        min_similarity=0.8,
    )
    assert [n.content_id for n in found] == [
        blocked.content_id,
        reviewed.content_id,
    ]
    assert [(n.decision, n.category) for n in found] == [
        ("block", "threat"),
        ("review_required", "insult"),
    ]
    assert all(0.8 <= n.similarity <= 1.0 for n in found)


async def test_vectors_of_another_model_are_never_compared(
    store: VectorStore,
) -> None:
    event = text()
    await store.upsert(
        event,
        unit(1, 0, 0, 0),
        model_version="old-model",
        decision=verdict(event, "block"),
    )
    assert (
        await store.search(unit(1, 0, 0, 0), model_version=MODEL, limit=5) == []
    )
    assert (
        await store.neighbours(
            unit(1, 0, 0, 0),
            exclude=uuid4(),
            model_version=MODEL,
            limit=5,
            min_similarity=0.1,
        )
        == []
    )


async def test_search_filters_by_decision_and_source(
    store: VectorStore,
) -> None:
    a, b, c = text("jigsaw"), text("api"), text("api")
    await store.upsert(
        a, unit(1, 0, 0, 0), model_version=MODEL, decision=verdict(a, "block")
    )
    await store.upsert(
        b,
        unit(1, 0.1, 0, 0),
        model_version=MODEL,
        decision=verdict(b, "allow", None),
    )
    await store.upsert(
        c, unit(1, 0.2, 0, 0), model_version=MODEL, decision=None
    )

    def ids(hits: list[SearchHit]) -> list[UUID]:
        return [h.content_id for h in hits]

    everything = await store.search(
        unit(1, 0, 0, 0), model_version=MODEL, limit=10
    )
    assert ids(everything) == [a.content_id, b.content_id, c.content_id]
    by_source = await store.search(
        unit(1, 0, 0, 0), model_version=MODEL, limit=10, source="api"
    )
    assert ids(by_source) == [b.content_id, c.content_id]
    pending = await store.search(
        unit(1, 0, 0, 0), model_version=MODEL, limit=10, decision="pending"
    )
    assert ids(pending) == [c.content_id]
    top1 = await store.search(unit(1, 0, 0, 0), model_version=MODEL, limit=1)
    assert ids(top1) == [a.content_id]


async def test_revisions_replace_the_point(store: VectorStore) -> None:
    first = text()
    second = first.model_copy(
        update={"idempotency_key": f"{first.content_id}:2"}
    )
    await store.upsert(
        first, unit(1, 0, 0, 0), model_version=MODEL, decision=None
    )
    await store.upsert(
        second, unit(0, 1, 0, 0), model_version=MODEL, decision=None
    )
    hits = await store.search(unit(0, 1, 0, 0), model_version=MODEL, limit=5)
    assert len(hits) == 1 and hits[0].similarity == pytest.approx(1.0)


async def test_ping_is_false_without_the_collection() -> None:
    client = AsyncQdrantClient(location=":memory:")
    missing = VectorStore(client, "missing")
    assert await missing.ping() is False
    assert await missing.reachable() is True
    await client.close()


def test_client_uses_settings_and_tls_from_the_url() -> None:
    settings = QdrantSettings(
        url="https://qdrant.example:6333", api_key=SecretStr("k")
    )
    client = create_client(settings)
    assert client is not None


# -- human reviews (Phase 4) ----------------------------------------------------------


def reviewed(
    decision: Decision, action: str, final: str | None = None
) -> AuditEvent:
    return AuditEvent(
        event_id=uuid4(),
        content_id=decision.content_id,
        decision_event_id=decision.event_id,
        action=action,  # type: ignore[arg-type]
        final_decision=final,  # type: ignore[arg-type]
        reviewer=Reviewer(id="r-1", role="auditor"),
        occurred_at=utcnow(),
    )


async def test_an_overturn_replaces_the_verdict_and_survives_redelivery(
    store: VectorStore,
) -> None:
    event = text()
    blocked = verdict(event, "block")
    await store.upsert(
        event, unit(1, 0, 0, 0), model_version=MODEL, decision=blocked
    )
    query = unit(1, 0.01, 0, 0)

    async def neighbour_ids() -> list[UUID]:
        found = await store.neighbours(
            query,
            exclude=uuid4(),
            model_version=MODEL,
            limit=5,
            min_similarity=0.5,
        )
        return [n.content_id for n in found]

    assert await neighbour_ids() == [event.content_id]
    await store.apply_review(reviewed(blocked, "escalate"))
    [hit] = await store.search(query, model_version=MODEL, limit=1)
    assert hit.decision == "block"  # escalation alone changes nothing

    await store.apply_review(reviewed(blocked, "overturn", "allow"))
    [hit] = await store.search(query, model_version=MODEL, limit=1)
    assert hit.decision == "allow"
    assert await neighbour_ids() == []  # no longer a sanctioned neighbour

    # The machine verdict arriving again must not undo the human one.
    await store.set_decision(blocked)
    [hit] = await store.search(query, model_version=MODEL, limit=1)
    assert hit.decision == "allow"


async def test_reviews_of_another_decision_do_not_touch_the_point(
    store: VectorStore,
) -> None:
    event = text()
    current = verdict(event, "review_required", "insult")
    await store.upsert(
        event, unit(1, 0, 0, 0), model_version=MODEL, decision=current
    )
    older = verdict(event, "block")  # same content, another decision
    await store.apply_review(reviewed(older, "overturn", "allow"))
    [hit] = await store.search(unit(1, 0, 0, 0), model_version=MODEL, limit=1)
    assert hit.decision == "review_required"
    # Confirming the current one keeps its verdict.
    await store.apply_review(reviewed(current, "confirm"))
    [hit] = await store.search(unit(1, 0, 0, 0), model_version=MODEL, limit=1)
    assert hit.decision == "review_required"


async def test_expiry_deletes_old_points_but_keeps_sanctioned_ones(
    store: VectorStore,
) -> None:
    now = utcnow()

    async def add(age_days: int, decision: str | None) -> ContentEvent:
        event = text().model_copy(
            update={"occurred_at": now - timedelta(days=age_days)}
        )
        await store.upsert(
            event,
            unit(1, 0, 0, 0),
            model_version=MODEL,
            decision=verdict(event, decision) if decision else None,
        )
        return event

    def review(event: ContentEvent, was: Decision, final: str) -> AuditEvent:
        return AuditEvent(
            event_id=uuid4(),
            content_id=event.content_id,
            decision_event_id=was.event_id,
            action="overturn",
            final_decision=final,  # type: ignore[arg-type]
            reviewer=Reviewer(id="r", role="auditor"),
            occurred_at=now,
        )

    old_allowed = await add(31, "allow")
    old_pending = await add(31, None)
    old_blocked = await add(31, "block")
    old_in_review = await add(400, "review_required")
    recent = await add(29, "allow")
    # The verdict in force counts, not the machine's.
    freed = await add(31, None)
    was_blocked = verdict(freed, "block")
    await store.set_decision(was_blocked)
    await store.apply_review(review(freed, was_blocked, "allow"))
    caught = await add(31, None)
    was_allowed = verdict(caught, "allow")
    await store.set_decision(was_allowed)
    await store.apply_review(review(caught, was_allowed, "block"))

    cutoff = now - timedelta(days=30)
    assert await store.expire(cutoff) == 3
    left = {
        hit.content_id
        for hit in await store.search(
            unit(1, 0, 0, 0), model_version=MODEL, limit=20
        )
    }
    assert left == {
        e.content_id for e in (old_blocked, old_in_review, recent, caught)
    }
    assert not left & {e.content_id for e in (old_allowed, old_pending, freed)}
    assert await store.expire(cutoff) == 0
