# services/embedding-worker/tests/test_embedding_worker.py
"""embedding-worker end to end: tiny model, in-process Qdrant, fake Kafka."""

import dataclasses
import logging
import os
import time
from collections.abc import Iterator
from datetime import timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from opentelemetry.sdk.trace import TracerProvider
from pydantic import SecretStr, ValidationError
from qdrant_client import AsyncQdrantClient

from embedding_worker.app import create_app
from embedding_worker.config import AppSettings, WorkerSettings
from embedding_worker.model import embedding_predict
from safestream_common.config import (
    ConsumerSettings,
    KafkaSettings,
    QdrantSettings,
    ServiceSettings,
    TopicSettings,
)
from safestream_common.schemas import (
    AuditEvent,
    ContentEvent,
    Decision,
    DlqEnvelope,
    ModelResult,
    Reviewer,
    Thresholds,
    parse,
    utcnow,
)
from safestream_common.testing import (
    FakeConsumerBackend,
    FakeProducerBackend,
    InMemoryResultRepository,
    record_of,
)
from safestream_db.audit import ReviewOutcome
from safestream_db.settings import DatabaseSettings
from safestream_ml.config import load_models_config
from safestream_ml.inference.embedding_predictor import TextEmbedder
from safestream_ml.testing import TINY_EMBEDDING_DIMENSION, write_tiny_models
from safestream_vectors.store import VectorStore

os.environ.setdefault("HF_HUB_DISABLE_PROGRESS_BARS", "1")
os.environ.setdefault("TRANSFORMERS_VERBOSITY", "error")
pytestmark = pytest.mark.filterwarnings(
    "ignore:Payload indexes have no effect:UserWarning"
)

TOKEN = "t" * 32
TOPICS = TopicSettings()


@pytest.fixture(autouse=True)
def _reset_logging() -> Iterator[None]:
    yield
    logging.getLogger().handlers = []


@pytest.fixture(scope="module")
def models_yaml(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return write_tiny_models(tmp_path_factory.mktemp("models"))


@pytest.fixture(scope="module")
def embedder(models_yaml: Path) -> TextEmbedder:
    return TextEmbedder.load(
        load_models_config(models_yaml).require("embedding")
    )


class DictReviews:
    def __init__(self) -> None:
        self.rows: dict[UUID, list[ReviewOutcome]] = {}

    async def of(self, decision_event_id: UUID) -> list[ReviewOutcome]:
        return self.rows.get(decision_event_id, [])


class DictDecisions:
    def __init__(self) -> None:
        self.rows: dict[str, Decision] = {}
        self.calls = 0
        # Lands between the first lookup and the upsert (see model.py).
        self.arrives_after_first_lookup: Decision | None = None

    async def find(self, idempotency_key: str) -> Decision | None:
        self.calls += 1
        found = self.rows.get(idempotency_key)
        if self.arrives_after_first_lookup is not None:
            late, self.arrives_after_first_lookup = (
                self.arrives_after_first_lookup,
                None,
            )
            self.rows[late.idempotency_key] = late
        return found


def verdict(
    event: ContentEvent, decision: str, category: str | None
) -> Decision:
    return Decision(
        event_id=uuid4(),
        content_id=event.content_id,
        idempotency_key=event.idempotency_key,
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


def settings(models_yaml: Path) -> AppSettings:
    return AppSettings(
        service=ServiceSettings(service_name="embedding-worker"),
        kafka=KafkaSettings(
            bootstrap_servers="unused:9092", client_id="embedding-worker"
        ),
        consumer=ConsumerSettings(
            group_id="embedding-worker", retry_attempts=1
        ),
        database=DatabaseSettings(
            host="unused",
            port=5432,
            db="x",
            user="x",
            password="x",  # type: ignore[arg-type]
        ),
        qdrant=QdrantSettings(url="http://unused:6333", api_key=SecretStr("k")),
        topics=TOPICS,
        worker=WorkerSettings(
            http_port=8080,
            models_config_path=models_yaml,
            embed_token=SecretStr(TOKEN),
            neighbour_min_similarity=0.5,
            retention_days=30,
        ),
    )


def wait_until(predicate: Any, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError("condition not met in time")


def store() -> VectorStore:
    return VectorStore(AsyncQdrantClient(location=":memory:"), "embeddings")


# -- settings ----------------------------------------------------------------------


def test_worker_settings_require_port_models_and_a_long_token() -> None:
    for name in (
        "WORKER_HTTP_PORT",
        "WORKER_MODELS_CONFIG_PATH",
        "WORKER_EMBED_TOKEN",
        "WORKER_RETENTION_DAYS",
    ):
        os.environ.pop(name, None)
    with pytest.raises(ValidationError) as info:
        WorkerSettings()  # type: ignore[call-arg]
    assert {e["loc"][0] for e in info.value.errors()} == {
        "http_port",
        "models_config_path",
        "embed_token",
        "retention_days",
    }
    with pytest.raises(ValidationError, match="at least 24"):
        WorkerSettings(
            http_port=1,
            models_config_path=Path("/x"),
            embed_token=SecretStr("short"),
            retention_days=30,
        )


# -- the predict adapter ------------------------------------------------------------


async def test_predict_reports_sanctioned_neighbours_and_indexes_the_item(
    embedder: TextEmbedder,
) -> None:
    vectors = store()
    await vectors.ensure_collection(embedder.dimension)
    decisions = DictDecisions()
    predict = embedding_predict(
        embedder,
        vectors,
        decisions,
        DictReviews(),
        model_version="tiny-0",
        neighbours_limit=5,
        min_similarity=0.5,
    )
    original = ContentEvent.new_text("you are an idiot", source="jigsaw")
    first = await predict(original)
    assert first.neighbours == [] and first.scores is None

    await vectors.set_decision(verdict(original, "block", "insult"))
    duplicate = ContentEvent.new_text("you are an idiot", source="api")
    second = await predict(duplicate)
    assert second.neighbours is not None
    [match] = second.neighbours
    assert match.content_id == original.content_id
    assert (match.decision, match.category) == ("block", "insult")
    assert match.similarity == pytest.approx(1.0, abs=1e-5)

    hits = await vectors.search(
        embedder.embed(["you are an idiot"])[0], model_version="tiny-0", limit=5
    )
    assert {h.content_id for h in hits} == {
        original.content_id,
        duplicate.content_id,
    }
    assert {h.content_id: h.decision for h in hits}[
        duplicate.content_id
    ] == "pending"
    await vectors.close()


async def test_a_decision_stored_before_the_upsert_is_copied_onto_the_point(
    embedder: TextEmbedder,
) -> None:
    vectors = store()
    await vectors.ensure_collection(embedder.dimension)
    decisions = DictDecisions()
    predict = embedding_predict(
        embedder,
        vectors,
        decisions,
        DictReviews(),
        model_version="tiny-0",
        neighbours_limit=5,
        min_similarity=0.5,
    )
    # Timed out earlier: the verdict exists when the embedding arrives.
    early = ContentEvent.new_text("hello world", source="api")
    decisions.rows[early.idempotency_key] = verdict(
        early, "review_required", "toxic"
    )
    await predict(early)
    # Lands between lookup and upsert: caught by the second lookup.
    racing = ContentEvent.new_text("lovely weather today", source="api")
    decisions.arrives_after_first_lookup = verdict(racing, "block", "threat")
    await predict(racing)

    hits = await vectors.search(
        embedder.embed(["hello world"])[0], model_version="tiny-0", limit=5
    )
    by_id = {h.content_id: (h.decision, h.category) for h in hits}
    assert by_id[early.content_id] == ("review_required", "toxic")
    assert by_id[racing.content_id] == ("block", "threat")
    await vectors.close()


# -- the service -----------------------------------------------------------------------


def test_worker_embeds_follows_decisions_and_serves_embed(
    models_yaml: Path,
) -> None:
    text = ContentEvent.new_text("great photo of the harbour", source="api")
    image = ContentEvent.new_image(
        "s3://raw-media/a.png", source="image-dataset"
    )
    producer = FakeProducerBackend()
    consumer = FakeConsumerBackend(
        batches=[[record_of(text), record_of(image)]]
    )
    decided = verdict(text, "allow", None)
    follower = FakeConsumerBackend()
    repo = InMemoryResultRepository()
    vectors = store()
    app = create_app(
        settings(models_yaml),
        producer_backend=producer,
        consumer_backend=consumer,
        decisions_consumer_backend=follower,
        repository=repo,
        repository_ping=repo.ping,
        decision_lookup=DictDecisions(),
        review_lookup=DictReviews(),
        vector_store=vectors,
        tracer_provider=TracerProvider(),
    )
    with TestClient(app) as client:
        wait_until(
            lambda: (
                client.get("/status").json().get("consumer", {}).get("received")
                == 2
            )
        )
        overturn = AuditEvent(
            event_id=uuid4(),
            content_id=text.content_id,
            decision_event_id=decided.event_id,
            action="overturn",
            final_decision="block",
            reviewer=Reviewer(id="r-1", role="auditor"),
            occurred_at=utcnow(),
        )
        follower.batches.append(
            [
                record_of(decided, topic=TOPICS.decisions),
                record_of(overturn, topic=TOPICS.audit),
                # Each topic has its own contract.
                record_of(decided, topic=TOPICS.audit),
            ]
        )
        wait_until(
            lambda: (
                client.get("/status")
                .json()
                .get("consumer_decisions", {})
                .get("received")
                == 3
            )
        )
        status = client.get("/status").json()
        ready = client.get("/readyz")

        unauthorised = client.post("/v1/embed", json={"texts": ["hi"]})
        wrong = client.post(
            "/v1/embed",
            json={"texts": ["hi"]},
            headers={"Authorization": "Bearer nope"},
        )
        auth = {"Authorization": f"Bearer {TOKEN}"}
        ok = client.post(
            "/v1/embed", json={"texts": ["hello world", "hi"]}, headers=auth
        )
        too_many = client.post(
            "/v1/embed", json={"texts": ["x"] * 17}, headers=auth
        )
        too_long = client.post(
            "/v1/embed", json={"texts": ["x" * 2001]}, headers=auth
        )
        empty = client.post("/v1/embed", json={"texts": []}, headers=auth)

    assert ready.status_code == 200, ready.json()
    assert set(ready.json()["checks"]) >= {
        "model",
        "consumer",
        "consumer_decisions",
        "vector_store",
        "database",
        "results_topic",
    }
    assert status["inference"]["processed"] == 1
    assert status["inference"]["skipped"] == 1
    assert status["vector_store"] == {
        "collection": "embeddings",
        "dimension": TINY_EMBEDDING_DIMENSION,
    }

    [result] = [
        parse(ModelResult, m["value"])
        for m in producer.on(TOPICS.embedding_results)
    ]
    assert result.worker == "embedding" and result.neighbours == []
    assert result.model.name == "tiny-embedding"
    assert producer.on(TOPICS.decisions) == []  # rule 4
    assert status["consumer_decisions"]["handled"] == 2
    [dead] = [parse(DlqEnvelope, m["value"]) for m in producer.on(TOPICS.dlq)]
    assert dead.error.type == "unexpected_schema"

    assert unauthorised.status_code == 401 and wrong.status_code == 401
    assert ok.status_code == 200
    body = ok.json()
    assert body["model"] == {"name": "tiny-embedding", "version": "tiny-0"}
    assert body["dimension"] == TINY_EMBEDDING_DIMENSION
    assert [len(v) for v in body["vectors"]] == [TINY_EMBEDDING_DIMENSION] * 2
    assert too_many.status_code == 422 and too_long.status_code == 422
    assert empty.status_code == 422


def test_embed_is_unavailable_until_the_model_is_loaded(
    models_yaml: Path,
) -> None:
    import asyncio

    gate = asyncio.Event()

    async def slow_load(spec: Any) -> TextEmbedder:
        await gate.wait()
        raise AssertionError("unreachable")  # pragma: no cover

    app = create_app(
        settings(models_yaml),
        producer_backend=FakeProducerBackend(),
        consumer_backend=FakeConsumerBackend(),
        decisions_consumer_backend=FakeConsumerBackend(),
        repository=InMemoryResultRepository(),
        repository_ping=InMemoryResultRepository().ping,
        decision_lookup=DictDecisions(),
        review_lookup=DictReviews(),
        vector_store=store(),
        load=slow_load,
        tracer_provider=TracerProvider(),
    )
    with TestClient(app) as client:
        response = client.post(
            "/v1/embed",
            json={"texts": ["hi"]},
            headers={"Authorization": f"Bearer {TOKEN}"},
        )
        ready = client.get("/readyz")
    assert response.status_code == 503
    assert ready.status_code == 503


async def test_reviews_made_before_the_embedding_are_not_lost(
    embedder: TextEmbedder,
) -> None:
    """The verdict timed out, a person reviewed it, then the embedding came.
    The follower had no point to update, so the upsert must catch up."""
    vectors = store()
    await vectors.ensure_collection(embedder.dimension)
    decisions, reviews = DictDecisions(), DictReviews()
    predict = embedding_predict(
        embedder,
        vectors,
        decisions,
        reviews,
        model_version="tiny-0",
        neighbours_limit=5,
        min_similarity=0.5,
    )
    event = ContentEvent.new_text("you are an idiot", source="api")
    decision = verdict(event, "review_required", "insult")
    decisions.rows[event.idempotency_key] = decision
    reviews.rows[decision.event_id] = [
        ReviewOutcome("escalate", None),
        ReviewOutcome("overturn", "block"),
    ]
    await predict(event)
    await predict(event)  # a replay overwrites the point and restores it

    [neighbour] = (
        await predict(ContentEvent.new_text("you are an idiot", source="api"))
    ).neighbours or []
    assert neighbour.content_id == event.content_id
    assert neighbour.decision == "block"


def test_old_embeddings_are_deleted_in_the_background(
    models_yaml: Path,
) -> None:
    old = ContentEvent.new_text("a month ago", source="api").model_copy(
        update={"occurred_at": utcnow() - timedelta(days=31)}
    )
    new = ContentEvent.new_text("just now", source="api")
    base = settings(models_yaml)
    app = create_app(
        dataclasses.replace(
            base,
            worker=base.worker.model_copy(
                update={"retention_interval_s": 0.05}
            ),
        ),
        producer_backend=FakeProducerBackend(),
        consumer_backend=FakeConsumerBackend(
            batches=[[record_of(old), record_of(new)]]
        ),
        decisions_consumer_backend=FakeConsumerBackend(),
        repository=InMemoryResultRepository(),
        repository_ping=InMemoryResultRepository().ping,
        decision_lookup=DictDecisions(),
        review_lookup=DictReviews(),
        vector_store=(vectors := store()),
        tracer_provider=TracerProvider(),
    )

    async def ids() -> set[UUID]:
        hits = await vectors.search(
            [1.0] + [0.0] * (TINY_EMBEDDING_DIMENSION - 1),
            model_version="tiny-0",
            limit=10,
        )
        return {h.content_id for h in hits}

    with TestClient(app) as client:
        portal = client.portal
        assert portal is not None
        wait_until(
            lambda: (
                client.get("/status").json().get("consumer", {}).get("handled")
                == 2
            )
        )
        wait_until(lambda: portal.call(ids) == {new.content_id})
        wait_until(
            lambda: client.get("/status").json()["retention"] is not None
        )
        status = client.get("/status").json()
    assert "embeddings_deleted" in status["retention"]
    assert status["job_failures"] == {}
