# services/decision-engine/tests/test_decision_engine_app.py
"""decision-engine end to end with in-memory Kafka and stores."""

import logging
import os
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from opentelemetry.sdk.trace import TracerProvider
from pydantic import ValidationError

from decision_engine.app import Stores, create_app
from decision_engine.config import AppSettings, EngineSettings
from decision_engine.policy import load_policy
from decision_engine.testing import (
    InMemoryContentStore,
    InMemoryDecisionStore,
    InMemoryPendingStore,
    InMemoryPolicyRegistry,
    InMemoryResultLookup,
)
from safestream_common.config import (
    ConsumerSettings,
    KafkaSettings,
    ServiceSettings,
    TopicSettings,
)
from safestream_common.fanout import InMemoryBroker
from safestream_common.schemas import (
    ContentEvent,
    Decision,
    DlqEnvelope,
    ModelRef,
    ModelResult,
    Worker,
    parse,
    utcnow,
)
from safestream_common.testing import (
    FakeConsumerBackend,
    FakeProducerBackend,
    record_of,
)
from safestream_db.settings import DatabaseSettings

REPO_POLICY = (
    Path(__file__).resolve().parents[3] / "shared" / "config" / "policies.yaml"
)
TOPICS = TopicSettings()


@pytest.fixture(autouse=True)
def _reset_logging() -> Iterator[None]:
    yield
    logging.getLogger().handlers = []


def settings(policy_path: Path = REPO_POLICY) -> AppSettings:
    return AppSettings(
        service=ServiceSettings(service_name="decision-engine"),
        kafka=KafkaSettings(
            bootstrap_servers="unused:9092", client_id="decision-engine"
        ),
        consumer=ConsumerSettings(
            group_id="decision-engine", retry_attempts=1
        ),
        database=DatabaseSettings(
            host="unused",
            port=5432,
            db="x",
            user="x",
            password="x",  # type: ignore[arg-type]
        ),
        topics=TOPICS,
        engine=EngineSettings(
            http_port=8080, policy_path=policy_path, sweep_interval_s=0.01
        ),
    )


def stores(
    results: InMemoryResultLookup, policies: InMemoryPolicyRegistry
) -> Stores:
    async def ping() -> bool:
        return True

    async def close() -> None:
        return None

    return Stores(
        decisions=InMemoryDecisionStore(),
        pending=InMemoryPendingStore(utcnow),
        results=results,
        content=InMemoryContentStore(),
        policies=policies,
        ping=ping,
        close=close,
    )


def result_for(
    event: ContentEvent, worker: Worker, scores: dict[str, float] | None
) -> ModelResult:
    return ModelResult(
        event_id=uuid4(),
        content_id=event.content_id,
        source_event_id=event.event_id,
        idempotency_key=event.idempotency_key,
        worker=worker,
        model=ModelRef(name=f"{worker}-model", version="rev1"),
        produced_at=utcnow(),
        latency_ms=1.0,
        scores=scores,
        neighbours=[] if worker == "embedding" else None,
    )


def wait_until(predicate: Any, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError("condition not met in time")


def test_engine_settings_require_port_and_policy_path() -> None:
    for name in ("ENGINE_HTTP_PORT", "ENGINE_POLICY_PATH"):
        os.environ.pop(name, None)
    with pytest.raises(ValidationError) as info:
        EngineSettings()  # type: ignore[call-arg]
    assert {e["loc"][0] for e in info.value.errors()} == {
        "http_port",
        "policy_path",
    }


def test_engine_joins_topics_registers_policy_and_dead_letters_garbage() -> (
    None
):
    text = ContentEvent.new_text("you are an idiot", source="jigsaw")
    image = ContentEvent.new_image(
        "s3://raw-media/a.png", source="image-dataset"
    )
    nlp = result_for(text, "nlp", {"toxic": 0.95})
    emb = result_for(text, "embedding", None)
    cv = result_for(image, "cv", {"nsfw": 0.02})
    results = InMemoryResultLookup()
    for r in (nlp, emb, cv):
        results.add(r)
    # A ModelResult on content.raw is a contract violation for that topic.
    wrong_topic = record_of(nlp, topic=TOPICS.raw)

    producer = FakeProducerBackend()
    consumer = FakeConsumerBackend(
        batches=[
            [
                record_of(text, topic=TOPICS.raw),
                record_of(nlp, topic=TOPICS.nlp_results),
                record_of(image, topic=TOPICS.raw),
                record_of(emb, topic=TOPICS.embedding_results),
                record_of(cv, topic=TOPICS.cv_results),
                wrong_topic,
            ]
        ]
    )
    policies = InMemoryPolicyRegistry()
    broker = InMemoryBroker()
    app = create_app(
        settings(),
        producer_backend=producer,
        consumer_backend=consumer,
        stores=stores(results, policies),
        broker=broker,
        tracer_provider=TracerProvider(),
    )
    with TestClient(app) as client:
        wait_until(
            lambda: (
                client.get("/status")
                .json()
                .get("consumer", {})
                .get("received")
                == 6
            )
        )
        status = client.get("/status").json()
        ready = client.get("/readyz")

    assert ready.status_code == 200, ready.json()
    policy = load_policy(REPO_POLICY)
    assert status["policy"] == {
        "version": policy.version,
        "sha256": policy.content_sha256(),
    }
    assert policies.rows[policy.version][0] == policy.content_sha256()
    assert status["engine"]["decided"] == {"block": 1, "allow": 1}

    decisions = [
        parse(Decision, m["value"]) for m in producer.on(TOPICS.decisions)
    ]
    by_content = {d.content_id: d for d in decisions}
    assert by_content[text.content_id].decision == "block"
    assert by_content[image.content_id].decision == "allow"
    assert all(d.policy_version == policy.version for d in decisions)
    # Message key is content_id, so verdicts stay ordered per content.
    assert {m["key"] for m in producer.on(TOPICS.decisions)} == {
        str(text.content_id).encode(),
        str(image.content_id).encode(),
    }

    # Both verdicts were announced for live views, with the stored text.
    announced = {m["data"]["content_id"]: m for _, m in broker.published}
    assert set(announced) == {str(text.content_id), str(image.content_id)}
    assert (
        announced[str(text.content_id)]["data"]["preview"]
        == "you are an idiot"
    )
    assert announced[str(image.content_id)]["data"]["content_type"] == "image"
    assert {c for c, _ in broker.published} == {"safestream:decisions"}
    assert status["engine"]["content_stored"] == 2

    [dead] = [parse(DlqEnvelope, m["value"]) for m in producer.on(TOPICS.dlq)]
    assert dead.error.type == "unexpected_schema"


def test_policy_conflict_stops_the_engine(tmp_path: Path) -> None:
    policies = InMemoryPolicyRegistry()
    policy = load_policy(REPO_POLICY)
    policies.rows[policy.version] = ("0" * 64, {})
    app = create_app(
        settings(),
        producer_backend=FakeProducerBackend(),
        consumer_backend=FakeConsumerBackend(),
        stores=stores(InMemoryResultLookup(), policies),
        broker=InMemoryBroker(),
        tracer_provider=TracerProvider(),
    )
    with TestClient(app) as client:
        wait_until(
            lambda: client.get("/status").json().get("phase") == "crashed"
        )
        status = client.get("/status").json()
        ready = client.get("/readyz")
    assert "PolicyConflict" in status["error"]
    assert ready.status_code == 503
