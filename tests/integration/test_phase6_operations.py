# tests/integration/test_phase6_operations.py
"""Phase 6 exit criteria: the runbooks work on the running stack.

* a dead letter is replayed once its cause is fixed, and replaying it again
  changes nothing (docs/runbooks/dlq-replay.md);
* a worker goes to another model version and back by editing `models.yaml`
  (docs/runbooks/rollback.md; only with the tiny test models);
* old embeddings expire in the real Qdrant (ADR-0023).
"""

import asyncio
import io
import subprocess
import uuid
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
import yaml
from PIL import Image
from pydantic import SecretStr
from stack import (
    TOPICS,
    api_key,
    env,
    get_json,
    http,
    kafka,
    query,
    wait_for,
)

from safestream_common.config import KafkaSettings, QdrantSettings
from safestream_common.dlq import Selection, read_all, replay, select, table
from safestream_common.kafka import ContractProducer, create_kafka_producer
from safestream_common.schemas import (
    ContentEvent,
    Decision,
    DlqEnvelope,
    Thresholds,
    utcnow,
)
from safestream_vectors.store import VectorStore, create_client

pytestmark = pytest.mark.integration


def operator() -> KafkaSettings:
    """The superuser, as `make dlq-replay` logs in."""
    return KafkaSettings(
        bootstrap_servers=kafka(),
        client_id="it-operator",
        security_protocol=env("KAFKA_SECURITY_PROTOCOL"),  # type: ignore[arg-type]
        sasl_mechanism=env("KAFKA_SASL_MECHANISM"),  # type: ignore[arg-type]
        sasl_username="safestream-admin",
        sasl_password=SecretStr(env("KAFKA_ADMIN_PASSWORD")),
    )


# -- DLQ replay ----------------------------------------------------------------


def upload(key: str) -> None:
    import boto3

    buffer = io.BytesIO()
    Image.new("RGB", (64, 64), "navy").save(buffer, format="PNG")
    boto3.client(
        "s3",
        endpoint_url=f"http://{env('HOST_BIND_ADDRESS')}:{env('MINIO_API_HOST_PORT')}",
        region_name=env("S3_REGION"),
        aws_access_key_id=env("MINIO_ROOT_USER"),
        aws_secret_access_key=env("MINIO_ROOT_PASSWORD"),
    ).put_object(
        Bucket=env("S3_BUCKET_RAW_MEDIA"), Key=key, Body=buffer.getvalue()
    )


async def dead_letters_of(content_id: uuid.UUID) -> list[DlqEnvelope]:
    envelopes, _ = await read_all(operator(), TOPICS.dlq)
    return [e for e in envelopes if e.content_id == content_id]


def results_of(event: ContentEvent) -> list[dict[str, Any]]:
    return asyncio.run(
        query(
            "SELECT event_id FROM model_results WHERE idempotency_key = :key",
            key=event.idempotency_key,
        )
    )


def test_a_dead_letter_is_replayed_after_its_cause_is_fixed() -> None:
    key = f"it/{uuid.uuid4()}.png"
    event = ContentEvent.new_image(
        f"s3://{env('S3_BUCKET_RAW_MEDIA')}/{key}", source="api"
    )

    async def publish() -> None:
        async with ContractProducer(create_kafka_producer(operator())) as out:
            await out.publish(TOPICS.raw, event)

    async def send_back(envelopes: list[DlqEnvelope]) -> int:
        producer = create_kafka_producer(operator())
        await producer.start()
        try:
            allowed = frozenset(TOPICS.all()) - {TOPICS.dlq}
            return await replay(envelopes, producer, allowed)
        finally:
            await producer.stop()

    # The image does not exist: cv-worker gives up at once.
    asyncio.run(publish())
    [dead] = wait_for(lambda: asyncio.run(dead_letters_of(event.content_id)))
    assert (dead.service, dead.error.type) == ("cv-worker", "media_not_found")
    assert results_of(event) == []

    # Replaying without fixing the cause: a second, linked dead letter.
    assert asyncio.run(send_back([dead])) == 1
    both = wait_for(
        lambda: (
            found
            if len(found := asyncio.run(dead_letters_of(event.content_id))) == 2
            else None
        )
    )
    chosen = select(both, Selection(error_types=frozenset({dead.error.type})))
    assert len(chosen) == 1 and chosen[0].event_id != dead.event_id
    assert "failed again" in table(both)

    upload(key)
    assert asyncio.run(send_back(chosen)) == 1
    [result] = wait_for(lambda: results_of(event))

    # Once more, for nothing: the stored result is reused.
    assert asyncio.run(send_back(chosen)) == 1
    url = f"http://{env('HOST_BIND_ADDRESS')}:{env('CV_WORKER_HTTP_HOST_PORT')}"
    wait_for(lambda: get_json(f"{url}/status")[1]["inference"]["duplicates"])
    assert results_of(event) == [result]
    assert len(asyncio.run(dead_letters_of(event.content_id))) == 2


# -- rollback ------------------------------------------------------------------


def nlp_version(expected: str) -> bool:
    url = (
        f"http://{env('HOST_BIND_ADDRESS')}:{env('NLP_WORKER_HTTP_HOST_PORT')}"
    )
    try:
        ready, _ = get_json(f"{url}/readyz")
        _, status = get_json(f"{url}/status")
    except OSError:
        return False  # restarting
    return ready == 200 and status["model"]["version"] == expected


def score_a_text(key: str) -> dict[str, Any]:
    """Submit a text and return the version that scored it, and the verdict."""
    base = f"http://{env('HOST_BIND_ADDRESS')}:{env('GATEWAY_HTTP_HOST_PORT')}"
    headers = {"X-API-Key": key}
    status, body, _ = http(
        "POST",
        f"{base}/v1/ingest",
        headers=headers,
        body={"text": f"rollback probe {uuid.uuid4()}"},
    )
    assert status == 202, body

    def decided() -> Any:
        status, decision, _ = http(
            "GET", f"{base}/v1/decisions/{body['content_id']}", headers=headers
        )
        return decision if status == 200 else None

    decision = wait_for(decided, timeout_s=60, every_s=0.5)
    return {m["worker"]: m["version"] for m in decision["model_versions"]}


def test_a_model_is_rolled_out_and_back_through_the_configuration() -> None:
    if env("MODELS_CONFIG_PATH") != "/models/models.yaml":
        pytest.skip("only with `make models-tiny`: it edits the model config")
    path = Path(env("MODELS_HOST_DIR")) / "models.yaml"
    original = path.read_text(encoding="utf-8")
    config = yaml.safe_load(original)
    before = config["nlp"]["version"]
    candidate = f"it-{uuid.uuid4().hex[:8]}"
    key = api_key("it-rollback", {"read", "ingest"}, "viewer")

    def deploy(content: str, version: str) -> None:
        path.write_text(content, encoding="utf-8")
        subprocess.run(
            ["docker", "compose", "restart", "nlp-worker"],
            check=True,
            capture_output=True,
        )
        wait_for(lambda: nlp_version(version), timeout_s=120, every_s=1)

    try:
        config["nlp"]["version"] = candidate
        deploy(yaml.safe_dump(config, sort_keys=False), candidate)
        assert score_a_text(key)["nlp"] == candidate
    finally:
        deploy(original, before)
    assert score_a_text(key)["nlp"] == before

    # Both versions, and what each one scored, stay on record.
    rows = asyncio.run(
        query("SELECT version FROM model_versions WHERE worker = 'nlp'")
    )
    assert {before, candidate} <= {r["version"] for r in rows}


# -- embedding expiry ----------------------------------------------------------


def test_old_embeddings_expire_in_qdrant_unless_sanctioned() -> None:
    settings = QdrantSettings(
        url=f"http://{env('HOST_BIND_ADDRESS')}:{env('QDRANT_HTTP_HOST_PORT')}",
        api_key=SecretStr(env("QDRANT_API_KEY")),
    )
    now = utcnow()

    async def scenario() -> None:
        # Its own collection, so the stack's data stays out of it.
        client = create_client(settings)
        store = VectorStore(client, f"it_expiry_{uuid.uuid4().hex[:8]}")
        try:
            await store.ensure_collection(4)
            kept = set()
            for age_days, decision, stays in (
                (31, "allow", False),
                (31, None, False),
                (31, "block", True),
                (31, "review_required", True),
                (29, "allow", True),
            ):
                event = ContentEvent.new_text("x", source="api").model_copy(
                    update={"occurred_at": now - timedelta(days=age_days)}
                )
                verdict = decision and Decision(
                    event_id=uuid.uuid4(),
                    content_id=event.content_id,
                    idempotency_key=event.idempotency_key,
                    decision=decision,  # type: ignore[arg-type]
                    reason="threshold",
                    scores={},
                    thresholds=Thresholds(review=0.4, block=0.8),
                    policy_version="it",
                    model_versions=[],
                    missing_workers=[],
                    decided_at=now,
                )
                await store.upsert(
                    event,
                    [1.0, 0.0, 0.0, 0.0],
                    model_version="it",
                    decision=verdict or None,
                )
                if stays:
                    kept.add(event.content_id)
            assert await store.expire(now - timedelta(days=30)) == 2
            hits = await store.search(
                [1.0, 0.0, 0.0, 0.0], model_version="it", limit=10
            )
            assert {h.content_id for h in hits} == kept
        finally:
            await client.delete_collection(store.collection)
            await store.close()

    asyncio.run(scenario())


def test_the_expiry_job_runs_in_the_embedding_worker() -> None:
    url = f"http://{env('HOST_BIND_ADDRESS')}:{env('EMBEDDING_WORKER_HTTP_HOST_PORT')}"
    status = wait_for(
        lambda: (
            body
            if (body := get_json(f"{url}/status")[1]).get("retention")
            else None
        )
    )
    assert status["job_failures"] == {}
    assert status["retention"]["embeddings_deleted"] >= 0
