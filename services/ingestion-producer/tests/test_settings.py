# services/ingestion-producer/tests/test_settings.py
"""ProducerSettings validation and environment loading."""

from pathlib import Path

import pytest
from pydantic import ValidationError

from ingestion_producer.config import AppSettings, ProducerSettings


def test_port_and_rate_are_required() -> None:
    with pytest.raises(ValidationError) as info:
        ProducerSettings()  # type: ignore[call-arg]
    missing = {err["loc"][0] for err in info.value.errors()}
    assert missing == {"http_port", "events_per_second"}


def test_compose_empty_strings_mean_unset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PRODUCER_HTTP_PORT", "8080")
    monkeypatch.setenv("PRODUCER_EVENTS_PER_SECOND", "5")
    monkeypatch.setenv("PRODUCER_SEED", "")
    monkeypatch.setenv("PRODUCER_JIGSAW_CSV", "")
    monkeypatch.setenv("PRODUCER_IMAGE_DIR", "")

    settings = ProducerSettings()  # type: ignore[call-arg]

    assert settings.seed is None
    assert settings.jigsaw_csv is None
    assert settings.image_dir is None


def test_jigsaw_source_needs_a_csv_path() -> None:
    with pytest.raises(ValidationError, match="PRODUCER_JIGSAW_CSV"):
        ProducerSettings(
            http_port=1, events_per_second=1, text_source="jigsaw"
        )
    settings = ProducerSettings(
        http_port=1,
        events_per_second=1,
        text_source="jigsaw",
        jigsaw_csv=Path("/datasets/train.csv"),
    )
    assert settings.jigsaw_csv == Path("/datasets/train.csv")


def test_directory_source_needs_a_path() -> None:
    with pytest.raises(ValidationError, match="PRODUCER_IMAGE_DIR"):
        ProducerSettings(
            http_port=1, events_per_second=1, image_source="directory"
        )


@pytest.mark.parametrize(
    ("source", "ratio", "expected"),
    [("synthetic", 0.3, 0.3), ("disabled", 0.3, 0.0), ("synthetic", 0.0, 0.0)],
)
def test_effective_image_ratio(
    source: str, ratio: float, expected: float
) -> None:
    settings = ProducerSettings(
        http_port=1,
        events_per_second=1,
        image_source=source,  # type: ignore[arg-type]
        image_ratio=ratio,
    )
    assert settings.effective_image_ratio == expected


@pytest.mark.parametrize(
    "field", [{"image_ratio": 1.5}, {"events_per_second": 0}, {"http_port": 0}]
)
def test_out_of_range_values_are_rejected(field: dict[str, float]) -> None:
    with pytest.raises(ValidationError):
        ProducerSettings(**{"http_port": 1, "events_per_second": 1, **field})  # type: ignore[arg-type]


def test_app_settings_load_everything_from_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    env = {
        "SERVICE_NAME": "ingestion-producer",
        "KAFKA_BOOTSTRAP_SERVERS": "redpanda:9092",
        "KAFKA_CLIENT_ID": "ingestion-producer",
        "S3_ENDPOINT_URL": "http://minio:9000",
        "S3_REGION": "us-east-1",
        "S3_ACCESS_KEY_ID": "producer",
        "S3_SECRET_ACCESS_KEY": "secret",
        "PRODUCER_HTTP_PORT": "8080",
        "PRODUCER_EVENTS_PER_SECOND": "5",
    }
    for key, value in env.items():
        monkeypatch.setenv(key, value)

    settings = AppSettings.from_env()

    assert settings.kafka.bootstrap_servers == "redpanda:9092"
    assert settings.storage.endpoint_url == "http://minio:9000"
    assert settings.topics.raw == "content.raw"
    assert settings.producer.http_port == 8080
