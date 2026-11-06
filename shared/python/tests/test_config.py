# shared/python/tests/test_config.py
"""Settings load from the environment and refuse unsafe defaults (rule 1)."""

import pytest
from pydantic import ValidationError

from safestream_common.config import (
    KafkaSettings,
    ServiceSettings,
    TopicSettings,
)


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
