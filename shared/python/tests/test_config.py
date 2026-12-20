# shared/python/tests/test_config.py
"""Settings load from the environment and refuse unsafe defaults (rule 1)."""

import pytest
from pydantic import ValidationError

from safestream_common.config import (
    KafkaSettings,
    ObjectStorageSettings,
    ServiceSettings,
    TopicSettings,
)


def test_object_storage_requires_explicit_credentials() -> None:
    with pytest.raises(ValidationError) as info:
        ObjectStorageSettings()  # type: ignore[call-arg]
    missing = {err["loc"][0] for err in info.value.errors()}
    assert {"region", "access_key_id", "secret_access_key"} <= missing


def test_object_storage_from_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("S3_ENDPOINT_URL", "http://minio:9000")
    monkeypatch.setenv("S3_REGION", "us-east-1")
    monkeypatch.setenv("S3_ACCESS_KEY_ID", "producer")
    monkeypatch.setenv("S3_SECRET_ACCESS_KEY", "s3cret")

    settings = ObjectStorageSettings()  # type: ignore[call-arg]

    assert settings.endpoint_url == "http://minio:9000"
    assert settings.bucket_raw_media == "raw-media"
    assert settings.force_path_style is True
    assert "s3cret" not in repr(settings)


def test_service_name_is_required() -> None:
    with pytest.raises(ValidationError):
        ServiceSettings()  # type: ignore[call-arg]


def test_service_settings_read_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SERVICE_NAME", "nlp-worker")
    monkeypatch.setenv("LOG_LEVEL", "DEBUG")
    monkeypatch.setenv("ENVIRONMENT", "ci")

    settings = ServiceSettings()  # type: ignore[call-arg]

    assert settings.service_name == "nlp-worker"
    assert settings.log_level == "DEBUG"
    assert settings.environment == "ci"
    assert settings.otel_enabled is False


def test_tracing_requires_an_endpoint(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SERVICE_NAME", "x")
    monkeypatch.setenv("OTEL_ENABLED", "true")
    with pytest.raises(ValidationError, match="OTEL_EXPORTER_OTLP_ENDPOINT"):
        ServiceSettings()  # type: ignore[call-arg]

    monkeypatch.setenv(
        "OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-collector:4317"
    )
    assert ServiceSettings().otel_enabled is True  # type: ignore[call-arg]


def test_kafka_has_no_default_broker() -> None:
    with pytest.raises(ValidationError) as info:
        KafkaSettings()  # type: ignore[call-arg]
    missing = {err["loc"][0] for err in info.value.errors()}
    assert {"bootstrap_servers", "client_id"} <= missing


def test_kafka_settings_from_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092")
    monkeypatch.setenv("KAFKA_CLIENT_ID", "ingestion-producer")

    settings = KafkaSettings()  # type: ignore[call-arg]

    assert settings.bootstrap_servers == "redpanda:9092"
    assert settings.security_protocol == "PLAINTEXT"


def test_sasl_requires_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker:9093")
    monkeypatch.setenv("KAFKA_CLIENT_ID", "x")
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    with pytest.raises(ValidationError, match="SASL"):
        KafkaSettings()  # type: ignore[call-arg]

    monkeypatch.setenv("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512")
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "svc")
    monkeypatch.setenv("KAFKA_SASL_PASSWORD", "s3cret")
    settings = KafkaSettings()  # type: ignore[call-arg]
    assert settings.sasl_password is not None
    assert "s3cret" not in repr(settings)


def test_topics_default_to_the_architecture_names() -> None:
    assert TopicSettings().all() == [
        "content.raw",
        "content.nlp.results",
        "content.cv.results",
        "content.embedding.results",
        "content.decisions",
        "content.audit",
        "content.dlq",
        "content.ground_truth",
    ]


def test_topics_can_be_overridden(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TOPIC_DLQ", "staging.content.dlq")
    assert TopicSettings().dlq == "staging.content.dlq"


def test_s3_client_factory_and_uri_parsing() -> None:
    from safestream_common.s3 import create_s3_client, parse_s3_uri

    client = create_s3_client(
        ObjectStorageSettings(
            endpoint_url="http://minio:9000",
            region="us-east-1",
            access_key_id="k",  # type: ignore[arg-type]
            secret_access_key="s",  # type: ignore[arg-type]
        )
    )
    assert client.meta.endpoint_url == "http://minio:9000"
    assert client.meta.config.s3["addressing_style"] == "path"
    assert parse_s3_uri("s3://raw-media/2026/01/a.png") == (
        "raw-media",
        "2026/01/a.png",
    )
    for bad in ("http://x/y", "s3://bucket-only", "s3:///key"):
        with pytest.raises(ValueError):
            parse_s3_uri(bad)


def test_qdrant_settings_require_url_and_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from safestream_common.config import QdrantSettings

    with pytest.raises(ValidationError) as info:
        QdrantSettings()  # type: ignore[call-arg]
    assert {e["loc"][0] for e in info.value.errors()} == {"url", "api_key"}

    monkeypatch.setenv("QDRANT_URL", "http://qdrant:6333")
    monkeypatch.setenv("QDRANT_API_KEY", "k3y")
    settings = QdrantSettings()  # type: ignore[call-arg]
    assert settings.collection == "moderated_content_embeddings"
    assert "k3y" not in repr(settings)
