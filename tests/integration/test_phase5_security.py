# tests/integration/test_phase5_security.py
"""Phase 5 exit criteria: the parts of docs/security-checklist.md that can be
checked against a running stack."""

import asyncio
from typing import Any

import boto3
import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import (
    GroupAuthorizationFailedError,
    KafkaConnectionError,
    KafkaError,
    TopicAuthorizationFailedError,
)
from botocore.exceptions import ClientError
from stack import (
    TOPICS,
    api_key,
    env,
    http,
    kafka,
    kafka_login,
    query,
    wait_for,
)

pytestmark = pytest.mark.integration


def login(service: str) -> dict[str, Any]:
    variable = f"KAFKA_PASSWORD_{service.upper().replace('-', '_')}"
    return {
        **kafka_login(),
        "sasl_plain_username": service,
        "sasl_plain_password": env(variable),
    }


async def can_write(service: str, topic: str) -> bool:
    producer = AIOKafkaProducer(**login(service), request_timeout_ms=10_000)
    await producer.start()
    try:
        # A tombstone no consumer accepts would pollute the DLQ, so ask for
        # the topic's metadata first: that alone needs a grant.
        await producer.partitions_for(topic)
        await producer.send_and_wait(topic, None, key=b"acl-test")
    except TopicAuthorizationFailedError:
        return False
    finally:
        await producer.stop()
    return True


async def can_read(service: str, topic: str, group: str) -> bool:
    consumer = AIOKafkaConsumer(
        topic, **login(service), group_id=group, enable_auto_commit=False
    )
    try:
        await consumer.start()
        await consumer.getmany(timeout_ms=3_000)
    except (TopicAuthorizationFailedError, GroupAuthorizationFailedError):
        return False
    finally:
        await consumer.stop()
    return True


@pytest.mark.parametrize(
    ("service", "topic"),
    [
        # Rule 4: nobody but decision-engine publishes verdicts.
        ("nlp-worker", TOPICS.decisions),
        ("cv-worker", TOPICS.decisions),
        ("embedding-worker", TOPICS.decisions),
        ("api-gateway", TOPICS.decisions),
        ("mlops-worker", TOPICS.decisions),
        ("ingestion-producer", TOPICS.decisions),
        # Nor may a worker forge content, reviews or another worker's results.
        ("nlp-worker", TOPICS.raw),
        ("nlp-worker", TOPICS.cv_results),
        ("decision-engine", TOPICS.audit),
    ],
)
def test_services_cannot_write_topics_they_do_not_own(
    service: str, topic: str
) -> None:
    assert not asyncio.run(can_write(service, topic))


@pytest.mark.parametrize(
    ("service", "topic", "group"),
    [
        # ADR-0009: nothing that decides may see the answers.
        ("decision-engine", TOPICS.ground_truth, "decision-engine-x"),
        ("nlp-worker", TOPICS.ground_truth, "nlp-worker-x"),
        ("nlp-worker", TOPICS.audit, "nlp-worker-x"),
        # Joining another service's group would steal its messages.
        ("nlp-worker", TOPICS.raw, "decision-engine"),
    ],
)
def test_services_cannot_read_what_is_not_theirs(
    service: str, topic: str, group: str
) -> None:
    assert not asyncio.run(can_read(service, topic, group))


def test_a_service_can_read_its_own_topic() -> None:
    assert asyncio.run(can_read("nlp-worker", TOPICS.raw, "nlp-worker-it"))


@pytest.mark.parametrize("password", [None, "wrong-password"])
def test_kafka_refuses_anonymous_and_wrong_logins(
    password: str | None,
) -> None:
    options = (
        {"bootstrap_servers": kafka()}
        if password is None
        else {**login("nlp-worker"), "sasl_plain_password": password}
    )

    async def connect() -> None:
        producer = AIOKafkaProducer(**options, request_timeout_ms=5_000)
        try:
            await producer.start()
        finally:
            await producer.stop()

    with pytest.raises((KafkaConnectionError, KafkaError)):
        asyncio.run(connect())


def s3(identity: str) -> Any:
    names = (
        ("MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD")
        if identity == "ROOT"
        else (
            f"{identity}_S3_ACCESS_KEY_ID",
            f"{identity}_S3_SECRET_ACCESS_KEY",
        )
    )
    return boto3.client(
        "s3",
        endpoint_url=f"http://{env('HOST_BIND_ADDRESS')}:{env('MINIO_API_HOST_PORT')}",
        region_name=env("S3_REGION"),
        aws_access_key_id=env(names[0]),
        aws_secret_access_key=env(names[1]),
    )


def test_storage_identities_are_limited_to_their_job() -> None:
    raw, mlflow = env("S3_BUCKET_RAW_MEDIA"), env("S3_BUCKET_MLFLOW")
    body = b"acl test"
    s3("PRODUCER").put_object(Bucket=raw, Key="acl/test", Body=body)
    s3("CV").get_object(Bucket=raw, Key="acl/test")
    refused = [
        lambda: s3("PRODUCER").get_object(Bucket=raw, Key="acl/test"),
        lambda: s3("CV").put_object(Bucket=raw, Key="acl/x", Body=body),
        lambda: s3("GATEWAY").put_object(Bucket=raw, Key="acl/x", Body=body),
        lambda: s3("MLFLOW").get_object(Bucket=raw, Key="acl/test"),
        lambda: s3("GATEWAY").list_objects_v2(Bucket=mlflow),
    ]
    for attempt in refused:
        with pytest.raises(ClientError, match="Access ?Denied"):
            attempt()
    s3("ROOT").delete_object(Bucket=raw, Key="acl/test")


def test_every_service_connects_with_its_own_database_role() -> None:
    rows = asyncio.run(
        query(
            "SELECT DISTINCT usename FROM pg_stat_activity"
            " WHERE datname = current_database() AND usename LIKE 'safestream%'"
            " AND usename <> current_user"
        )
    )
    connected = {r["usename"] for r in rows}
    assert "safestream_app" not in connected
    assert connected >= {
        "safestream_nlp_worker",
        "safestream_cv_worker",
        "safestream_embedding_worker",
        "safestream_decision_engine",
        "safestream_api_gateway",
        "safestream_mlops_worker",
    }


def test_personal_data_is_masked_before_it_is_stored() -> None:
    base = f"http://{env('HOST_BIND_ADDRESS')}:{env('GATEWAY_HTTP_HOST_PORT')}"
    headers = {"X-API-Key": api_key("it-pii", {"ingest", "read"})}
    status, accepted, _ = http(
        "POST",
        f"{base}/v1/ingest",
        headers=headers,
        body={"text": "call ana@example.com or +34 612 345 678 at night"},
    )
    assert status == 202
    url = f"{base}/v1/decisions/{accepted['content_id']}"

    def text() -> str | None:
        status, body, _ = http("GET", url, headers=headers)
        return body["content"]["text"] if status == 200 else None

    assert (
        wait_for(text, timeout_s=60, every_s=0.5)
        == "call [email] or [phone] at night"
    )
    rows = asyncio.run(
        query("SELECT 1 FROM content_events WHERE text LIKE '%ana@example%'")
    )
    assert rows == []


def test_retention_is_configured_and_running() -> None:
    days = int(env("RETENTION_CONTENT_DAYS"))
    [policy] = asyncio.run(query("SELECT * FROM retention_policy"))
    assert policy["content_days"] == days
    assert policy["review_days"] == int(env("RETENTION_REVIEW_DAYS")) >= 184
    [runs] = asyncio.run(
        query(
            "SELECT count(*) AS n FROM retention_runs"
            " WHERE ran_at > now() - interval '2 hours'"
        )
    )
    assert runs["n"] > 0

    admin = s3("ROOT")
    for bucket in (env("S3_BUCKET_RAW_MEDIA"), env("S3_BUCKET_QUARANTINE")):
        [rule] = admin.get_bucket_lifecycle_configuration(Bucket=bucket)[
            "Rules"
        ]
        assert rule["Status"] == "Enabled"
        assert rule["Expiration"]["Days"] == days
