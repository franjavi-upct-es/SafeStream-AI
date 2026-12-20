# shared/python/tests/test_models.py
"""Behaviour of the contract models beyond fixture parity."""

import base64
import json
from datetime import UTC, datetime, timedelta, timezone
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError

from safestream_common.schemas import (
    ContentEvent,
    DlqEnvelope,
    make_idempotency_key,
    schema_errors,
)


def test_new_text_builds_a_schema_valid_event() -> None:
    cid = uuid4()
    event = ContentEvent.new_text(
        "hello world",
        source="api",
        content_id=cid,
        content_version=7,
        metadata={"lang": "en"},
    )

    assert event.content_id == cid
    assert event.idempotency_key == f"{cid}:7"
    assert event.occurred_at.tzinfo is not None
    assert schema_errors("content_event", event.to_document()) == []


def test_new_image_builds_a_schema_valid_event() -> None:
    event = ContentEvent.new_image(
        "s3://raw-media/a/b.png", source="image-dataset"
    )
    doc = event.to_document()

    assert doc["payload"] == {"media_ref": "s3://raw-media/a/b.png"}
    assert schema_errors("content_event", doc) == []


def test_serialization_omits_absent_optionals() -> None:
    doc = ContentEvent.new_text("x", source="api").to_document()
    assert "metadata" not in doc["payload"]
    assert "media_ref" not in doc["payload"]


def test_serialized_timestamps_keep_their_offset() -> None:
    tz = timezone(timedelta(hours=2))
    event = ContentEvent.new_text(
        "x", source="api", occurred_at=datetime(2026, 10, 29, 18, 0, tzinfo=tz)
    )
    assert event.to_document()["occurred_at"] == "2026-10-29T18:00:00+02:00"


def test_naive_datetime_is_rejected() -> None:
    with pytest.raises(ValidationError):
        ContentEvent.new_text(
            "x", source="api", occurred_at=datetime(2026, 1, 1)
        )


def test_text_event_cannot_carry_media() -> None:
    event = ContentEvent.new_text("x", source="api")
    data = event.model_dump()
    data["payload"]["media_ref"] = "s3://raw-media/k"
    with pytest.raises(ValidationError, match="no media_ref"):
        ContentEvent.model_validate(data)


def test_models_are_immutable() -> None:
    event = ContentEvent.new_text("x", source="api")
    with pytest.raises(ValidationError):
        event.source = "jigsaw"  # type: ignore[misc]


@pytest.mark.parametrize("version", [-1, 1_000_000_000])
def test_idempotency_key_rejects_out_of_range_versions(version: int) -> None:
    with pytest.raises(ValueError):
        make_idempotency_key(uuid4(), version)


def test_idempotency_key_is_stable() -> None:
    cid = UUID("3f2b8c1e-9a4d-4e6b-8f0a-1c2d3e4f5a6b")
    assert make_idempotency_key(cid, 1) == make_idempotency_key(cid, 1)
    assert (
        make_idempotency_key(cid) == "3f2b8c1e-9a4d-4e6b-8f0a-1c2d3e4f5a6b:1"
    )


def test_dlq_envelope_preserves_original_bytes() -> None:
    cid = uuid4()
    value = b"\xff\xfe not json"
    envelope = DlqEnvelope.from_failed_record(
        service="nlp-worker",
        consumer_group="safestream-nlp-worker",
        topic="content.raw",
        partition=1,
        offset=42,
        key=str(cid).encode(),
        value=value,
        headers=[
            ("schema", b"content_event"),
            ("blob", b"\xff"),
            ("empty", None),
        ],
        error_type="deserialization",
        error_message="bad bytes",
        attempts=1,
        content_id=cid,
    )

    assert base64.b64decode(envelope.original.value_b64) == value
    assert envelope.original.key_b64 is not None
    assert base64.b64decode(envelope.original.key_b64) == str(cid).encode()
    assert envelope.original.headers == {
        "schema": "content_event",
        "blob.b64": "/w==",
    }
    assert envelope.failed_at.tzinfo == UTC
    assert schema_errors("dlq_envelope", envelope.to_document()) == []


def test_dlq_envelope_truncates_long_messages_and_handles_missing_key() -> (
    None
):
    envelope = DlqEnvelope.from_failed_record(
        service="cv-worker",
        consumer_group="g",
        topic="content.raw",
        partition=0,
        offset=0,
        key=None,
        value=b"{}",
        headers=[],
        error_type="model_error",
        error_message="x" * 10_000,
        attempts=3,
    )

    doc = envelope.to_document()
    assert len(doc["error"]["message"]) == 4000
    assert "key_b64" not in doc["original"]
    assert "content_id" not in doc
    assert schema_errors("dlq_envelope", doc) == []


def test_strict_models_reject_python_strings_for_uuids_outside_json() -> None:
    # Strict mode: code must build models with real UUIDs; JSON input is the
    # only place strings are converted. Catches accidental str ids.
    doc = json.loads(ContentEvent.new_text("x", source="api").to_json_bytes())
    with pytest.raises(ValidationError):
        ContentEvent.model_validate(doc)
    assert (
        ContentEvent.model_validate_json(json.dumps(doc)).payload.text == "x"
    )
