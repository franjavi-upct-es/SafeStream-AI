# tests/integration/test_phase1_smoke.py
"""Phase 1 exit criteria against a running `core` stack.

    make up && make smoke

Every address and credential comes from the same `.env` Compose uses
(`make smoke` exports it), so nothing here is hard-coded (rule 1).

Checks:
  * the producer is ready and every contract topic exists;
  * events on content.raw satisfy the JSON Schema and the Pydantic model,
    are keyed by content_id and carry the contract and trace headers;
  * image events reference objects that exist in MinIO, with matching type,
    size and checksum;
  * with the Jigsaw source, every ground-truth event matches a content event;
  * the data stores reject unauthenticated access.
"""

import asyncio
import json
import os
import re
import socket
import urllib.error
import urllib.request
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any

import boto3
import pytest
from aiokafka import AIOKafkaConsumer, ConsumerRecord

from safestream_common.config import TopicSettings
from safestream_common.schemas import ContentEvent, GroundTruth, parse

pytestmark = pytest.mark.integration

SAMPLE_SIZE = 40
CONSUME_TIMEOUT_S = 60.0
TRACEPARENT = re.compile(r"^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$")


def env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        pytest.skip(f"{name} is not set; run through `make smoke`")
    return value


@dataclass(frozen=True)
class Stack:
    host: str
    kafka: str
    producer_url: str
    minio_url: str
    qdrant_url: str
    redis_port: int


@pytest.fixture(scope="module")
def stack() -> Stack:
    host = env("HOST_BIND_ADDRESS")
    return Stack(
        host=host,
        kafka=f"{env('REDPANDA_EXTERNAL_ADVERTISED_HOST')}:{env('REDPANDA_KAFKA_HOST_PORT')}",
        producer_url=f"http://{host}:{env('PRODUCER_HTTP_HOST_PORT')}",
        minio_url=f"http://{host}:{env('MINIO_API_HOST_PORT')}",
        qdrant_url=f"http://{host}:{env('QDRANT_HTTP_HOST_PORT')}",
        redis_port=int(env("REDIS_HOST_PORT")),
    )


def http_get(
    url: str, headers: dict[str, str] | None = None
) -> tuple[int, Any]:
    request = urllib.request.Request(url, headers=headers or {})
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, json.loads(response.read() or b"null")
    except urllib.error.HTTPError as exc:
        return exc.code, None


async def consume(
    bootstrap: str,
    topic: str,
    *,
    want: int,
    timeout_s: float,
    until: Callable[[list[ConsumerRecord[bytes, bytes]]], bool] | None = None,
) -> list[ConsumerRecord[bytes, bytes]]:
    """Read up to `want` records from the start of `topic`, stopping early
    once `until(records)` holds."""
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=bootstrap,
        group_id=f"smoke-{uuid.uuid4()}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    await consumer.start()
    records: list[ConsumerRecord[bytes, bytes]] = []
    try:
        deadline = asyncio.get_running_loop().time() + timeout_s
        while len(records) < want:
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                break
            batch = await consumer.getmany(
                timeout_ms=int(min(remaining, 2) * 1000)
            )
            for partition_records in batch.values():
                records.extend(partition_records)
            if until is not None and until(records):
                break
    finally:
        await consumer.stop()
    return records[:want]


@pytest.fixture(scope="module")
def raw_records(stack: Stack) -> list[ConsumerRecord[bytes, bytes]]:
    records = asyncio.run(
        consume(
            stack.kafka,
            TopicSettings().raw,
            want=SAMPLE_SIZE,
            timeout_s=CONSUME_TIMEOUT_S,
        )
    )
    assert len(records) == SAMPLE_SIZE, (
        f"expected {SAMPLE_SIZE} events on content.raw, got {len(records)}"
    )
    return records


@pytest.fixture(scope="module")
def raw_events(
    raw_records: list[ConsumerRecord[bytes, bytes]],
) -> list[ContentEvent]:
    return [parse(ContentEvent, record.value) for record in raw_records]


@pytest.fixture(scope="module")
def s3_admin() -> Iterator[Any]:
    yield boto3.client(
        "s3",
        endpoint_url=f"http://{env('HOST_BIND_ADDRESS')}:{env('MINIO_API_HOST_PORT')}",
        region_name=env("S3_REGION"),
        aws_access_key_id=env("MINIO_ROOT_USER"),
        aws_secret_access_key=env("MINIO_ROOT_PASSWORD"),
    )


# -- service and topics -------------------------------------------------------


def test_producer_is_ready(stack: Stack) -> None:
    status, body = http_get(f"{stack.producer_url}/readyz")
    assert status == 200, body
    assert body["checks"] == {
        "kafka": "ok",
        "object_storage": "ok",
        "pipeline": "ok",
    }


def test_producer_reports_no_failures(stack: Stack) -> None:
    status, body = http_get(f"{stack.producer_url}/status")
    assert status == 200
    assert body["crashed"] is False
    assert sum(body["failed"].values()) == 0, body["last_error"]


def test_every_contract_topic_exists(stack: Stack) -> None:
    async def topics() -> set[str]:
        consumer = AIOKafkaConsumer(bootstrap_servers=stack.kafka)
        await consumer.start()
        try:
            return await consumer.topics()
        finally:
            await consumer.stop()

    assert set(TopicSettings().all()) <= asyncio.run(topics())


# -- content.raw --------------------------------------------------------------


def test_events_are_keyed_and_carry_contract_headers(
    raw_records: list[ConsumerRecord[bytes, bytes]],
    raw_events: list[ContentEvent],
) -> None:
    for record, event in zip(raw_records, raw_events, strict=True):
        headers = {k: v.decode() for k, v in record.headers}
        assert record.key == str(event.content_id).encode()
        assert headers["schema"] == "content_event"
        assert headers["schema_version"] == event.schema_version
        assert headers["idempotency_key"] == event.idempotency_key
        assert TRACEPARENT.match(headers["traceparent"]), headers[
            "traceparent"
        ]


def test_stream_mixes_text_and_images(raw_events: list[ContentEvent]) -> None:
    kinds = {event.content_type for event in raw_events}
    expected = {"text", "image"}
    if os.environ.get("PRODUCER_IMAGE_SOURCE") == "disabled":
        expected = {"text"}
    assert kinds == expected


def test_events_have_unique_ids(raw_events: list[ContentEvent]) -> None:
    assert len({e.event_id for e in raw_events}) == len(raw_events)
    assert len({e.content_id for e in raw_events}) == len(raw_events)


def test_image_events_reference_matching_objects(
    raw_events: list[ContentEvent], s3_admin: Any
) -> None:
    images = [e for e in raw_events if e.content_type == "image"]
    if not images:
        pytest.skip("no image events in the sample")
    for event in images:
        assert event.payload.media_ref is not None
        bucket, key = event.payload.media_ref.removeprefix("s3://").split(
            "/", 1
        )
        head = s3_admin.head_object(Bucket=bucket, Key=key)
        metadata = event.payload.metadata or {}
        assert head["ContentType"] == metadata["mime_type"]
        assert head["ContentLength"] == metadata["size_bytes"]
        assert head["Metadata"]["sha256"] == metadata["sha256"]
        assert head["Metadata"]["content-id"] == str(event.content_id)


# -- content.ground_truth -----------------------------------------------------


def test_ground_truth_matches_content_events(stack: Stack) -> None:
    if os.environ.get("PRODUCER_TEXT_SOURCE") != "jigsaw":
        pytest.skip("ground truth is only produced by labelled sources")

    async def both() -> tuple[list[Any], list[Any]]:
        truth = await consume(
            stack.kafka, TopicSettings().ground_truth, want=10, timeout_s=30
        )
        wanted = {parse(GroundTruth, r.value).content_id for r in truth}

        def all_found(records: list[ConsumerRecord[bytes, bytes]]) -> bool:
            # Partitions are read in batches, not in global order, so the
            # matching events may sit deep in a long-running stream.
            seen = {r.key for r in records}
            return all(str(c).encode() in seen for c in wanted)

        raw = await consume(
            stack.kafka,
            TopicSettings().raw,
            want=1_000_000,
            timeout_s=60,
            until=all_found,
        )
        return truth, raw

    truth_records, raw_records = asyncio.run(both())
    assert truth_records, "no events on content.ground_truth"
    raw_by_id = {}
    for r in raw_records:
        try:
            raw_by_id[parse(ContentEvent, r.value).content_id] = r
        except ValueError:
            continue  # malformed probes published by the DLQ tests
    for record in truth_records:
        truth = parse(GroundTruth, record.value)
        assert record.key == str(truth.content_id).encode()
        assert truth.taxonomy == "jigsaw_toxic_comment"
        assert truth.content_id in raw_by_id, (
            "ground truth without content event"
        )
        raw = parse(ContentEvent, raw_by_id[truth.content_id].value)
        assert raw.source == "jigsaw"
        assert "toxic" not in raw.to_json_bytes().decode()


# -- data stores reject anonymous access ---------------------------------------


def test_qdrant_requires_an_api_key(stack: Stack) -> None:
    assert http_get(f"{stack.qdrant_url}/collections")[0] == 401
    status, _ = http_get(
        f"{stack.qdrant_url}/collections",
        headers={"api-key": env("QDRANT_API_KEY")},
    )
    assert status == 200


def test_redis_requires_a_password(stack: Stack) -> None:
    with socket.create_connection(
        (stack.host, stack.redis_port), timeout=5
    ) as conn:
        conn.sendall(b"PING\r\n")
        assert conn.recv(128).startswith(b"-NOAUTH")


def test_minio_rejects_anonymous_reads(stack: Stack) -> None:
    status, _ = http_get(f"{stack.minio_url}/{env('S3_BUCKET_RAW_MEDIA')}")
    assert status == 403
