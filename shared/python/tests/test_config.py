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


@pytest.fixture(autouse=True)
def clear_settings_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "S3_ENDPOINT_URL",
        "S3_REGION",
        "S3_ACCESS_KEY_ID",
        "S3_SECRET_ACCESS_KEY",
        "S3_BUCKET_RAW_MEDIA",
        "S3_FORCE_PATH_STYLE",
        "SERVICE_NAME",
        "LOG_LEVEL",
        "ENVIRONMENT",
        "OTEL_ENABLED",
        "OTEL_EXPORTER_OTLP_ENDPOINT",
        "KAFKA_BOOTSTRAP_SERVERS",
        "KAFKA_CLIENT_ID",
        "KAFKA_SECURITY_PROTOCOL",
        "KAFKA_SASL_MECHANISM",
        "KAFKA_SASL_USERNAME",
        "KAFKA_SASL_PASSWORD",
        "TOPIC_RAW",
        "TOPIC_NLP_RESULTS",
        "TOPIC_CV_RESULTS",
        "TOPIC_EMBEDDING_RESULTS",
        "TOPIC_DECISIONS",
        "TOPIC_AUDIT",
        "TOPIC_DLQ",
        "TOPIC_GROUND_TRUTH",
    ):
        monkeypatch.delenv(name, raising=False)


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
