# tests/integration/test_phase2_workers.py
"""Phase 2 exit criteria against a running `core,ml` stack.

    make up && make smoke

Checks:
  * both workers are ready (model loaded, consumer polling, DB, storage);
  * text events get nlp results, image events get cv results, in Postgres
    and on the results topics, all schema-valid;
  * (rule 4, only decision-engine publishes verdicts, is checked in
    test_phase3_decisions.py now that verdicts exist);
  * a malformed message is dead-lettered by both workers, bytes intact;
  * a redelivered event is not scored twice (idempotency);
  * p95 latency is measured for both workers.
"""

import asyncio
import base64
import uuid

import pytest
from aiokafka import AIOKafkaProducer
from stack import TOPICS, env, get_json, kafka, query, read_topic, wait_for

from safestream_common.schemas import (
    ContentEvent,
    DlqEnvelope,
    ModelResult,
    parse,
)

pytestmark = pytest.mark.integration

SAMPLE = 30


def worker_url(name: str) -> str:
    port = env(
        "NLP_WORKER_HTTP_HOST_PORT"
        if name == "nlp"
        else "CV_WORKER_HTTP_HOST_PORT"
    )
    return f"http://{env('HOST_BIND_ADDRESS')}:{port}"


@pytest.fixture(scope="module")
def sample() -> list[ContentEvent]:
    records = asyncio.run(read_topic(TOPICS.raw, SAMPLE, 60))
    events = []
    for record in records:
        try:
            events.append(parse(ContentEvent, record.value))
        except Exception:
            continue  # malformed probes from earlier runs
    assert len(events) >= SAMPLE // 2
    return events


@pytest.mark.parametrize("worker", ["nlp", "cv"])
def test_worker_is_ready(worker: str) -> None:
    status, body = wait_for(
        lambda: (r := get_json(f"{worker_url(worker)}/readyz"))[0] == 200 and r
    )
    assert status == 200
    expected = {"model", "results_topic", "database", "consumer"}
    if worker == "cv":
        expected.add("object_storage")
    assert set(body["checks"]) == expected
    assert all(v == "ok" for v in body["checks"].values())


def test_every_sampled_event_gets_a_result_from_the_right_worker(
    sample: list[ContentEvent],
) -> None:
    expected = {
        (e.idempotency_key, "nlp" if e.content_type == "text" else "cv")
        for e in sample
    }

    def stored() -> set[tuple[str, str]] | None:
        rows = asyncio.run(
            query(
                "SELECT idempotency_key, worker FROM model_results"
                " WHERE idempotency_key = ANY(:keys)"
                " AND worker IN ('nlp', 'cv')",
                keys=[k for k, _ in expected],
            )
        )
        found = {(r["idempotency_key"], r["worker"]) for r in rows}
        return found if expected <= found else None

    found = wait_for(stored)
    # Each event is scored only by the worker for its content type.
    assert found == expected


@pytest.mark.parametrize(
    ("worker", "topic"),
    [("nlp", TOPICS.nlp_results), ("cv", TOPICS.cv_results)],
)
def test_results_topics_carry_valid_results(worker: str, topic: str) -> None:
    records = asyncio.run(read_topic(topic, 10, 60))
    assert records, f"no messages on {topic}"
    for record in records:
        result = parse(ModelResult, record.value)
        headers = {k: v.decode() for k, v in record.headers}
        assert result.worker == worker
        assert record.key == str(result.content_id).encode()
        assert headers["schema"] == "model_result"
        assert result.scores and all(
            0 <= v <= 1 for v in result.scores.values()
        )


def test_malformed_messages_are_dead_lettered_by_both_workers() -> None:
    marker = f"not-json-{uuid.uuid4()}".encode()

    async def produce() -> None:
        producer = AIOKafkaProducer(bootstrap_servers=kafka())
        await producer.start()
        try:
            await producer.send_and_wait(
                TOPICS.raw, value=marker, key=b"probe"
            )
        finally:
            await producer.stop()

    asyncio.run(produce())
    encoded = base64.b64encode(marker).decode()

    def envelopes() -> list[DlqEnvelope] | None:
        found = [
            env
            for r in asyncio.run(read_topic(TOPICS.dlq, 10_000, 5))
            if (env := parse(DlqEnvelope, r.value)).original.value_b64
            == encoded
        ]
        return (
            found
            if {e.service for e in found} >= {"nlp-worker", "cv-worker"}
            else None
        )

    found = wait_for(envelopes, timeout_s=90, every_s=3)
    for envelope in found:
        assert envelope.error.type == "deserialization"
        assert envelope.source.topic == TOPICS.raw
        assert base64.b64decode(envelope.original.value_b64) == marker


def test_redelivered_event_is_not_scored_twice(
    sample: list[ContentEvent],
) -> None:
    event = next(e for e in sample if e.content_type == "text")
    before = get_json(f"{worker_url('nlp')}/status")[1]["inference"][
        "duplicates"
    ]

    async def republish() -> None:
        producer = AIOKafkaProducer(bootstrap_servers=kafka())
        await producer.start()
        try:
            await producer.send_and_wait(
                TOPICS.raw,
                value=event.to_json_bytes(),
                key=str(event.content_id).encode(),
                headers=[
                    ("schema", b"content_event"),
                    ("schema_version", b"1.0"),
                ],
            )
        finally:
            await producer.stop()

    asyncio.run(republish())
    wait_for(
        lambda: (
            get_json(f"{worker_url('nlp')}/status")[1]["inference"][
                "duplicates"
            ]
            > before
        ),
        timeout_s=90,
    )
    rows = asyncio.run(
        query(
            "SELECT count(*) AS n FROM model_results"
            " WHERE idempotency_key = :key AND worker = 'nlp'",
            key=event.idempotency_key,
        )
    )
    assert rows[0]["n"] == 1


def test_p95_latency_is_measured_for_both_workers() -> None:
    rows = asyncio.run(
        query(
            "SELECT worker, count(*) AS n,"
            " percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms) AS p95"
            " FROM model_results GROUP BY worker"
        )
    )
    by_worker = {r["worker"]: r for r in rows}
    assert {"nlp", "cv"} <= set(by_worker)
    for worker in ("nlp", "cv"):
        assert by_worker[worker]["n"] > 0
        assert by_worker[worker]["p95"] is not None
        print(
            f"{worker}: {by_worker[worker]['n']} results, inference p95 {by_worker[worker]['p95']:.1f} ms"
        )
