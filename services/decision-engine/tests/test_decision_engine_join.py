# services/decision-engine/tests/test_decision_engine_join.py
"""The join, the sweeper and replay, against in-memory stores and Kafka."""

import asyncio
from datetime import timedelta
from typing import Any
from uuid import uuid4

import pytest

from decision_engine.engine import (
    DecisionEngine,
    build_decision,
    matches,
    reproduce,
)
from decision_engine.policy import Policy, decide
from decision_engine.testing import (
    InMemoryContentStore,
    InMemoryDecisionStore,
    InMemoryPendingStore,
    InMemoryResultLookup,
    ManualClock,
)
from safestream_common.config import TopicSettings
from safestream_common.fanout import InMemoryBroker
from safestream_common.kafka import ContractProducer
from safestream_common.schemas import (
    ContentEvent,
    Decision,
    DecisionValue,
    ModelRef,
    ModelResult,
    Neighbour,
    Worker,
    parse,
    utcnow,
)
from safestream_common.testing import FakeProducerBackend, record_of

TOPICS = TopicSettings()


def policy() -> Policy:
    return Policy.model_validate(
        {
            "version": "test-1",
            "required_workers": {"text": ["nlp", "embedding"], "image": ["cv"]},
            "result_timeout_ms": 5000,
            "thresholds": {"review": 0.35, "block": 0.75},
            "category_thresholds": {"threat": {"review": 0.25, "block": 0.6}},
            "semantic_override": {
                "enabled": True,
                "min_similarity": 0.92,
                "block_categories": ["threat"],
            },
        }
    )


class Harness:
    def __init__(self) -> None:
        self.clock = ManualClock()
        self.decisions = InMemoryDecisionStore()
        self.pending = InMemoryPendingStore(self.clock)
        self.results = InMemoryResultLookup()
        self.backend = FakeProducerBackend()
        self.producer = ContractProducer(self.backend)
        self.content_store = InMemoryContentStore()
        self.broker = InMemoryBroker()
        self.engine = DecisionEngine(
            policy=policy(),
            content=self.content_store,
            broker=self.broker,
            decisions_channel="test:decisions",
            decisions=self.decisions,
            pending=self.pending,
            results=self.results,
            producer=self.producer,
            topics=TOPICS,
            clock=self.clock,
            lease=timedelta(seconds=30),
            sweep_batch=10,
            sweep_interval_s=0.01,
        )

    async def start(self) -> "Harness":
        await self.producer.start()
        return self

    def published(self) -> list[Decision]:
        return [
            parse(Decision, m["value"])
            for m in self.backend.on(TOPICS.decisions)
        ]

    async def content(self, event: ContentEvent) -> None:
        await self.engine.handle(event, record_of(event))

    async def result(self, result: ModelResult) -> None:
        # Workers persist before publishing, so the lookup sees it first.
        self.results.add(result)
        await self.engine.handle(result, record_of(result))


@pytest.fixture
async def h() -> Harness:
    return await Harness().start()


def result_for(
    event: ContentEvent,
    worker: Worker,
    *,
    scores: dict[str, float] | None = None,
    neighbours: list[Neighbour] | None = None,
) -> ModelResult:
    return ModelResult(
        event_id=uuid4(),
        content_id=event.content_id,
        source_event_id=event.event_id,
        idempotency_key=event.idempotency_key,
        worker=worker,
        model=ModelRef(name=f"{worker}-model", version="rev1"),
        produced_at=utcnow(),
        latency_ms=3.0,
        scores=scores,
        neighbours=neighbours
        if neighbours is not None
        else ([] if worker == "embedding" else None),
    )


def neighbour(
    similarity: float, decision: DecisionValue, category: str
) -> Neighbour:
    return Neighbour(
        content_id=uuid4(),
        similarity=similarity,
        category=category,
        decision=decision,
    )


# -- joining ----------------------------------------------------------------------


async def test_text_is_decided_once_every_required_worker_reported(
    h: Harness,
) -> None:
    event = ContentEvent.new_text("you are an idiot", source="api")
    await h.content(event)
    await h.result(
        result_for(event, "nlp", scores={"toxic": 0.9, "insult": 0.8})
    )
    assert h.published() == []  # embedding still missing
    assert event.idempotency_key in h.pending.rows

    await h.result(result_for(event, "embedding"))

    [decision] = h.published()
    assert decision.decision == "block"
    assert decision.reason == "threshold"
    assert (decision.category, decision.score) == ("toxic", 0.9)
    assert decision.content_id == event.content_id
    assert decision.idempotency_key == event.idempotency_key
    assert decision.policy_version == "test-1"
    assert [(m.worker, m.name) for m in decision.model_versions] == [
        ("embedding", "embedding-model"),
        ("nlp", "nlp-model"),
    ]
    assert decision.missing_workers == []
    assert decision.decided_at == h.clock.now
    assert h.decisions.rows[event.idempotency_key] == decision
    assert h.pending.rows == {}
    assert h.engine.stats.decided == {"block": 1}


async def test_image_needs_only_cv(h: Harness) -> None:
    event = ContentEvent.new_image(
        "s3://raw-media/a.png", source="image-dataset"
    )
    await h.content(event)
    await h.result(result_for(event, "cv", scores={"nsfw": 0.1}))
    [decision] = h.published()
    assert decision.decision == "allow"
    assert [m.worker for m in decision.model_versions] == ["cv"]


async def test_results_may_arrive_before_the_content_event(h: Harness) -> None:
    event = ContentEvent.new_text("hello", source="api")
    await h.result(result_for(event, "embedding"))
    assert h.pending.rows[event.idempotency_key].content_type == "text"
    await h.result(result_for(event, "nlp", scores={"toxic": 0.01}))
    [decision] = h.published()
    assert decision.decision == "allow"

    # The content event arriving last republishes the same verdict.
    await h.content(event)
    assert h.published() == [decision, decision]
    assert h.engine.stats.duplicates == 1


async def test_late_results_are_ignored_and_never_change_the_verdict(
    h: Harness,
) -> None:
    event = ContentEvent.new_text("hello", source="api")
    await h.content(event)
    h.clock.advance(timedelta(seconds=6))
    await h.engine.sweep_once()
    [decision] = h.published()
    assert decision.reason == "incomplete_results"

    await h.result(result_for(event, "nlp", scores={"toxic": 0.99}))
    assert h.published() == [decision]
    assert h.engine.stats.late_results == 1
    assert h.pending.rows == {}


async def test_redelivered_results_do_not_duplicate_the_decision(
    h: Harness,
) -> None:
    event = ContentEvent.new_text("hi", source="api")
    nlp = result_for(event, "nlp", scores={"toxic": 0.4})
    emb = result_for(event, "embedding")
    for r in (nlp, emb, nlp, emb):
        await h.result(r)
    assert len(h.decisions.rows) == 1
    assert len(h.published()) == 1
    assert h.engine.stats.late_results == 2


async def test_results_of_unrequired_workers_are_not_used(h: Harness) -> None:
    # A stray cv score on a text item must not influence the verdict.
    event = ContentEvent.new_text("hi", source="api")
    h.results.add(result_for(event, "cv", scores={"nsfw": 0.99}))
    await h.result(result_for(event, "nlp", scores={"toxic": 0.01}))
    await h.result(result_for(event, "embedding"))
    [decision] = h.published()
    assert decision.decision == "allow"
    assert "nsfw" not in decision.scores


async def test_semantic_override_is_recorded_in_the_decision(
    h: Harness,
) -> None:
    event = ContentEvent.new_text("same old threat", source="api")
    match = neighbour(0.97, "block", "threat")
    await h.result(result_for(event, "nlp", scores={"toxic": 0.05}))
    await h.result(result_for(event, "embedding", neighbours=[match]))
    [decision] = h.published()
    assert decision.decision == "block"
    assert decision.reason == "semantic_override"
    assert decision.semantic_match is not None
    assert decision.semantic_match.content_id == match.content_id
    assert decision.semantic_match.similarity == match.similarity


# -- timeouts ----------------------------------------------------------------------------


async def test_sweeper_decides_expired_items_with_what_is_available(
    h: Harness,
) -> None:
    event = ContentEvent.new_text("hello", source="api")
    await h.content(event)
    await h.result(result_for(event, "nlp", scores={"toxic": 0.2}))

    h.clock.advance(timedelta(seconds=4))
    assert await h.engine.sweep_once() == 0
    h.clock.advance(timedelta(seconds=1))
    assert await h.engine.sweep_once() == 1

    [decision] = h.published()
    assert decision.decision == "review_required"
    assert decision.reason == "incomplete_results"
    assert decision.missing_workers == ["embedding"]
    assert decision.scores == {"toxic": 0.2}
    assert [m.worker for m in decision.model_versions] == ["nlp"]
    assert h.pending.rows == {}


async def test_sweeper_publishes_a_stored_but_unpublished_decision(
    h: Harness,
) -> None:
    # Simulates a crash after `save` and before `publish`.
    event = ContentEvent.new_text("hello", source="api")
    await h.content(event)
    nlp = result_for(event, "nlp", scores={"toxic": 0.0})
    emb = result_for(event, "embedding")
    h.results.add(nlp)
    h.results.add(emb)
    h.backend.fail_next = 1_000
    with pytest.raises(Exception):  # noqa: B017 - any producer failure
        await h.engine.try_decide(
            event.idempotency_key, event.content_id, "text", force=False
        )
    stored = h.decisions.rows[event.idempotency_key]
    assert event.idempotency_key in h.pending.rows

    h.backend.fail_next = 0
    h.clock.advance(timedelta(seconds=5))
    await h.engine.sweep_once()
    assert h.published() == [stored]
    assert h.engine.stats.republished == 1
    assert h.pending.rows == {}


async def test_claimed_items_are_leased(h: Harness) -> None:
    event = ContentEvent.new_text("hello", source="api")
    await h.content(event)
    h.decisions.fail_save = 1
    h.clock.advance(timedelta(seconds=5))
    with pytest.raises(ConnectionError):
        await h.engine.sweep_once()
    # The failed claim holds the item for the lease, then it is retried.
    assert await h.engine.sweep_once() == 0
    h.clock.advance(timedelta(seconds=30))
    assert await h.engine.sweep_once() == 1
    assert len(h.published()) == 1


async def test_sweeper_loop_survives_errors_and_stops(h: Harness) -> None:
    event = ContentEvent.new_text("hello", source="api")
    await h.content(event)
    h.clock.advance(timedelta(seconds=5))
    h.decisions.fail_save = 1
    stop = asyncio.Event()
    task = asyncio.create_task(h.engine.run_sweeper(stop))
    for _ in range(200):
        if h.engine.stats.sweep_errors >= 1:
            break
        await asyncio.sleep(0.005)
    h.clock.advance(timedelta(seconds=31))
    for _ in range(200):
        if h.published():
            break
        await asyncio.sleep(0.005)
    stop.set()
    await asyncio.wait_for(task, timeout=1)
    assert h.engine.stats.sweep_errors == 1
    assert len(h.published()) == 1


# -- replay -------------------------------------------------------------------------------


async def test_stored_decisions_can_be_reproduced(h: Harness) -> None:
    events = [ContentEvent.new_text(f"t{i}", source="api") for i in range(4)]
    inputs: list[tuple[dict[str, float], list[Neighbour]]] = [
        ({"toxic": 0.9}, []),
        ({"toxic": 0.4, "threat": 0.3}, []),
        ({"toxic": 0.01}, [neighbour(0.95, "block", "threat")]),
        ({"toxic": 0.2}, []),
    ]
    for event, (scores, neighbours) in zip(events[:3], inputs[:3], strict=True):
        await h.result(result_for(event, "nlp", scores=scores))
        await h.result(result_for(event, "embedding", neighbours=neighbours))
    # The last one times out without its embedding, then it arrives late.
    await h.result(result_for(events[3], "nlp", scores=inputs[3][0]))
    h.clock.advance(timedelta(seconds=5))
    await h.engine.sweep_once()
    h.results.add(result_for(events[3], "embedding"))

    stored = h.published()
    assert [d.decision for d in stored] == [
        "block",
        "review_required",
        "block",
        "review_required",
    ]
    for decision in stored:
        replay = reproduce(
            decision,
            policy(),
            await h.results.find_all(decision.idempotency_key),
        )
        assert matches(decision, replay), decision


def test_matches_detects_a_different_outcome() -> None:
    event = ContentEvent.new_text("x", source="api")
    nlp = result_for(event, "nlp", scores={"toxic": 0.9})
    emb = result_for(event, "embedding")
    outcome = decide(policy(), {"nlp": nlp, "embedding": emb}, set())
    decision = build_decision(
        outcome,
        policy=policy(),
        idempotency_key=event.idempotency_key,
        content_id=event.content_id,
        results={"nlp": nlp, "embedding": emb},
        decided_at=utcnow(),
    )
    assert matches(decision, outcome)
    lowered = decide(
        policy(),
        {
            "nlp": result_for(event, "nlp", scores={"toxic": 0.1}),
            "embedding": emb,
        },
        set(),
    )
    assert not matches(decision, lowered)


def test_stats_are_json_friendly() -> None:
    stats: dict[str, Any] = Harness().engine.stats.as_dict()
    assert stats["decided"] == {} and stats["sweeps"] == 0


# -- content and live fan-out (Phase 4) ------------------------------------------------


async def test_content_is_stored_once_and_announced_with_its_verdict(
    h: Harness,
) -> None:
    event = ContentEvent.new_text("you are an idiot", source="jigsaw")
    await h.content(event)
    await h.content(event)  # redelivery
    assert h.engine.stats.content_stored == 1
    assert (
        h.content_store.rows[event.idempotency_key].text == "you are an idiot"
    )

    await h.result(result_for(event, "nlp", scores={"toxic": 0.9}))
    await h.result(result_for(event, "embedding"))
    [(channel, message)] = h.broker.published
    assert channel == "test:decisions"
    assert message["type"] == "decision"
    data = message["data"]
    assert data["decision"] == "block" and data["source"] == "jigsaw"
    assert data["preview"] == "you are an idiot"
    assert data["event_id"] == str(h.published()[0].event_id)

    # Republishing for a redelivered content event is not a new verdict.
    await h.content(event)
    assert len(h.broker.published) == 1


async def test_verdicts_without_content_are_announced_without_text(
    h: Harness,
) -> None:
    image = ContentEvent.new_image("s3://raw-media/a.png", source="api")
    await h.result(result_for(image, "cv", scores={"nsfw": 0.1}))
    [(_, message)] = h.broker.published
    assert message["data"]["content_type"] == "image"
    assert (
        message["data"]["preview"] is None and message["data"]["source"] is None
    )


async def test_a_fanout_outage_never_blocks_a_decision(h: Harness) -> None:
    h.broker.fail = True
    event = ContentEvent.new_text("hello", source="api")
    await h.result(result_for(event, "nlp", scores={"toxic": 0.0}))
    await h.result(result_for(event, "embedding"))
    assert len(h.published()) == 1
    assert h.engine.stats.fanout_failed == 1
    assert h.engine.stats.fanout_published == 0


async def test_the_sweeper_announces_a_recovered_decision(h: Harness) -> None:
    event = ContentEvent.new_text("hello", source="api")
    await h.content(event)
    h.results.add(result_for(event, "nlp", scores={"toxic": 0.0}))
    h.results.add(result_for(event, "embedding"))
    h.backend.fail_next = 1_000
    with pytest.raises(Exception):  # noqa: B017 - any producer failure
        await h.engine.try_decide(
            event.idempotency_key, event.content_id, "text", force=False
        )
    assert h.broker.published == []
    h.backend.fail_next = 0
    h.clock.advance(timedelta(seconds=5))
    await h.engine.sweep_once()
    assert len(h.broker.published) == 1


# -- Phase 5: PII redaction ------------------------------------------------------


async def test_personal_data_is_masked_in_the_stored_copy_and_the_preview() -> (
    None
):
    from safestream_common.fanout import InMemoryBroker
    from safestream_common.redaction import PatternRedactor

    h = Harness()
    broker = InMemoryBroker()
    h.engine._redactor = PatternRedactor()
    h.engine._broker = broker
    event = ContentEvent.new_text("his mail is ana@upct.es", source="api")
    await h.engine.handle(event, record_of(event))
    stored = await h.engine._content.get(event.idempotency_key)
    assert stored is not None and stored.text == "his mail is [email]"
    assert event.payload.text == "his mail is ana@upct.es"
    assert h.engine.stats.redactions == {"email": 1}

    await h.engine.try_decide(
        event.idempotency_key, event.content_id, "text", force=True
    )
    [(_, message)] = broker.published
    assert message["data"]["preview"] == "his mail is [email]"
