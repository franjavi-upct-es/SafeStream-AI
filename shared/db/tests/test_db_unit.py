# shared/db/tests/test_db_unit.py
"""Database package logic that needs no server: settings, mapping, revisions."""

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from alembic.script import ScriptDirectory
from pydantic import ValidationError

from safestream_common.schemas import (
    ContentEvent,
    ModelRef,
    ModelResult,
    Neighbour,
    utcnow,
)
from safestream_db.cli import alembic_config
from safestream_db.results import result_to_row, row_to_result
from safestream_db.roles import SERVICE_GRANTS
from safestream_db.settings import (
    DatabaseSettings,
    RetentionSettings,
    RoleSettings,
)
from safestream_db.tables import metadata, model_results


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    import os

    for name in list(os.environ):
        if name.startswith(("POSTGRES_", "RETENTION_")):
            monkeypatch.delenv(name, raising=False)


def settings(**overrides: object) -> DatabaseSettings:
    base: dict[str, object] = {
        "host": "postgres",
        "port": 5432,
        "db": "safestream",
        "user": "worker",
        "password": "p@ss:/word",
    }
    return DatabaseSettings(**{**base, **overrides})  # type: ignore[arg-type]


def test_connection_settings_are_all_required() -> None:
    with pytest.raises(ValidationError) as info:
        DatabaseSettings()  # type: ignore[call-arg]
    missing = {e["loc"][0] for e in info.value.errors()}
    assert missing == {"host", "port", "db", "user", "password"}


def test_url_escapes_credentials_and_hides_password() -> None:
    url = settings().url()
    assert url.drivername == "postgresql+asyncpg"
    assert url.password == "p@ss:/word"
    rendered = url.render_as_string(hide_password=False)
    assert "p%40ss%3A%2Fword@postgres:5432/safestream" in rendered
    assert "p@ss" not in str(url)


PASSWORDS = {name: f"password-of-{name}" for name in SERVICE_GRANTS}


def test_every_service_role_needs_its_own_password() -> None:
    with pytest.raises(ValidationError) as info:
        RoleSettings()  # type: ignore[call-arg]
    assert {e["loc"][0] for e in info.value.errors()} == set(SERVICE_GRANTS)
    with pytest.raises(ValidationError):
        RoleSettings(**{**PASSWORDS, "api_gateway": "short"})  # type: ignore[arg-type]

    settings = RoleSettings(**PASSWORDS, mlflow="password-of-mlflow")  # type: ignore[arg-type]
    assert settings.passwords() == PASSWORDS  # mlflow is not one of ours


def test_reviews_are_kept_for_at_least_six_months() -> None:
    RetentionSettings(content_days=30, review_days=184)
    with pytest.raises(ValidationError):
        RetentionSettings(content_days=30, review_days=183)
    with pytest.raises(ValidationError):
        RetentionSettings(content_days=0, review_days=184)


def make_result(**overrides: object) -> ModelResult:
    event = ContentEvent.new_text("x", source="api")
    base: dict[str, object] = {
        "event_id": uuid4(),
        "content_id": event.content_id,
        "source_event_id": event.event_id,
        "idempotency_key": event.idempotency_key,
        "worker": "nlp",
        "model": ModelRef(name="toxic-bert", version="4d6c22e"),
        "produced_at": utcnow(),
        "latency_ms": 12.5,
        "scores": {"toxic": 0.4},
    }
    return ModelResult(**{**base, **overrides})  # type: ignore[arg-type]


def test_scores_round_trip_through_a_row() -> None:
    result = make_result()
    occurred = datetime.now(UTC) - timedelta(seconds=1)
    row = result_to_row(result, source_occurred_at=occurred)

    assert row["model_name"] == "toxic-bert"
    assert row["source_occurred_at"] == occurred
    assert row["neighbours"] is None
    assert row_to_result(row) == result


def test_neighbours_round_trip_through_jsonb() -> None:
    neighbour = Neighbour(
        content_id=uuid4(), similarity=0.9, category="insult", decision="block"
    )
    result = make_result(
        worker="embedding", scores=None, neighbours=[neighbour]
    )
    row = result_to_row(result, source_occurred_at=utcnow())

    assert row["neighbours"] == [
        {
            "content_id": str(neighbour.content_id),
            "similarity": 0.9,
            "category": "insult",
            "decision": "block",
        }
    ]
    assert row_to_result(row) == result


def test_rows_cover_every_column_except_server_defaults() -> None:
    row = result_to_row(make_result(), source_occurred_at=utcnow())
    assert set(row) == {c.name for c in model_results.columns} - {"created_at"}


def test_revision_history_is_linear_with_a_single_head() -> None:
    scripts = ScriptDirectory.from_config(alembic_config())
    assert scripts.get_heads() == ["0005"]
    assert [r.revision for r in scripts.walk_revisions()] == [
        "0005",
        "0004",
        "0003",
        "0002",
        "0001",
    ]


def writers(table: str) -> set[str]:
    return {
        service
        for service, grants in SERVICE_GRANTS.items()
        if "INSERT" in grants.tables.get(table, ())
    }


def test_each_table_is_written_by_the_services_that_own_it() -> None:
    assert writers("decisions") == {"decision_engine"}  # rule 4
    assert writers("policy_versions") == {"decision_engine"}
    assert writers("content_events") == {"decision_engine"}
    assert writers("audit_reviews") == {"api_gateway"}
    assert writers("api_clients") == {"api_gateway"}
    assert writers("ground_truth") == {"mlops_worker"}
    workers = {"nlp_worker", "cv_worker", "embedding_worker"}
    assert writers("model_results") == writers("model_versions") == workers
    # Only the owner (safestream-db migrate, purge_expired) writes these.
    assert writers("retention_policy") == writers("retention_runs") == set()


def test_only_the_working_table_is_mutable() -> None:
    for service, grants in SERVICE_GRANTS.items():
        assert set(grants.tables) <= set(metadata.tables), service
        for table, privileges in grants.tables.items():
            assert "TRUNCATE" not in privileges
            mutable = {"UPDATE", "DELETE"} & set(privileges)
            assert bool(mutable) == (table == "pending_decisions"), (
                service,
                table,
            )
    updates = {
        (service, table, columns)
        for service, grants in SERVICE_GRANTS.items()
        for table, by_privilege in grants.columns.items()
        for privilege, columns in by_privilege.items()
        if privilege != "SELECT"
    }
    assert updates == {("api_gateway", "api_clients", ("revoked_at",))}


def test_nothing_that_decides_can_see_ground_truth_or_text() -> None:
    readers = {
        s for s, g in SERVICE_GRANTS.items() if "ground_truth" in g.tables
    }
    assert readers == {"mlops_worker"}  # ADR-0009
    monitor = SERVICE_GRANTS["mlops_worker"]
    assert "content_events" not in monitor.tables
    visible = monitor.columns["content_events"]["SELECT"]
    assert not {"text", "media_ref", "metadata"} & set(visible)


def test_decision_round_trips_through_a_row() -> None:
    from safestream_common.schemas import Decision
    from safestream_db.decisions import decision_to_row, row_to_decision

    event = ContentEvent.new_text("x", source="api")
    decision = Decision(
        event_id=uuid4(),
        content_id=event.content_id,
        idempotency_key=event.idempotency_key,
        decision="block",
        reason="semantic_override",
        category="insult",
        score=0.41,
        scores={"insult": 0.41, "toxic": 0.2},
        semantic_match={  # type: ignore[arg-type]
            "content_id": uuid4(),
            "similarity": 0.97,
            "category": "threat",
        },
        thresholds={"review": 0.35, "block": 0.75},  # type: ignore[arg-type]
        policy_version="2026.11.1",
        model_versions=[
            {"worker": "nlp", "name": "toxic-bert", "version": "4d6c22e"},  # type: ignore[list-item]
        ],
        missing_workers=[],
        decided_at=utcnow(),
    )
    row = decision_to_row(decision)
    assert row["semantic_match"]["similarity"] == 0.97
    assert row["model_versions"] == [
        {"worker": "nlp", "name": "toxic-bert", "version": "4d6c22e"}
    ]
    assert row_to_decision(row) == decision


def test_decision_rows_cover_every_column_except_server_defaults() -> None:
    from safestream_common.schemas import Decision
    from safestream_db.decisions import decision_to_row
    from safestream_db.tables import decisions

    event = ContentEvent.new_text("x", source="api")
    decision = Decision(
        event_id=uuid4(),
        content_id=event.content_id,
        idempotency_key=event.idempotency_key,
        decision="review_required",
        reason="incomplete_results",
        scores={},
        thresholds={"review": 0.35, "block": 0.75},  # type: ignore[arg-type]
        policy_version="p1",
        model_versions=[],
        missing_workers=["nlp"],
        decided_at=utcnow(),
    )
    row = decision_to_row(decision)
    assert set(row) == {c.name for c in decisions.columns} - {"created_at"}
    assert row["semantic_match"] is None and row["category"] is None


def test_content_rows_cover_every_column_except_server_defaults() -> None:
    from safestream_db.content import content_to_row, row_to_content
    from safestream_db.tables import content_events

    event = ContentEvent.new_text(
        "hello", source="api", metadata={"lang": "en"}
    )
    row = content_to_row(event)
    assert set(row) == {c.name for c in content_events.columns} - {
        "stored_at",
        "text_length",
    }
    stored = row_to_content(row)
    assert (stored.text, stored.media_ref, stored.metadata) == (
        "hello",
        None,
        {"lang": "en"},
    )
    image = content_to_row(
        ContentEvent.new_image("s3://raw-media/a.png", source="image-dataset")
    )
    assert (
        image["text"] is None and image["media_ref"] == "s3://raw-media/a.png"
    )


def test_review_round_trips_through_a_row() -> None:
    from safestream_common.schemas import AuditEvent, Reviewer
    from safestream_db.audit import review_to_row, row_to_review
    from safestream_db.tables import audit_reviews

    review = AuditEvent(
        event_id=uuid4(),
        content_id=uuid4(),
        decision_event_id=uuid4(),
        action="overturn",
        final_decision="allow",
        reviewer=Reviewer(id=str(uuid4()), role="auditor"),
        note="sarcasm, not a threat",
        occurred_at=utcnow(),
    )
    previous = uuid4()
    row = review_to_row(review, previous)
    assert set(row) == {c.name for c in audit_reviews.columns} - {"created_at"}
    stored = row_to_review({**row, "created_at": utcnow()})
    assert stored.event == review and stored.previous_review_id == previous


@pytest.mark.parametrize(
    "value",
    ["", "not-base64!", "aGVsbG8", "MjAyNi0xMS0yMlQxMDowMDowMHxub3QtYS11dWlk"],
)
def test_bad_cursors_are_rejected(value: str) -> None:
    from safestream_db.audit import decode_cursor

    with pytest.raises(ValueError):
        decode_cursor(value)


def test_cursors_round_trip() -> None:
    from safestream_db.audit import decode_cursor, encode_cursor

    cursor = (datetime(2026, 11, 22, 10, 0, tzinfo=UTC), uuid4())
    assert decode_cursor(encode_cursor(cursor)) == cursor


def test_client_activity_respects_expiry_and_revocation() -> None:
    from safestream_db.clients import ApiClientRecord

    now = utcnow()
    client = ApiClientRecord(
        id=uuid4(),
        name="ui",
        key_sha256="a" * 64,
        scopes=frozenset({"read"}),
        role=None,
        rate_limit_per_minute=60,
        created_at=now,
        expires_at=None,
        revoked_at=None,
    )
    assert client.active(now)
    from dataclasses import replace

    assert not replace(client, expires_at=now - timedelta(seconds=1)).active(
        now
    )
    assert replace(client, expires_at=now + timedelta(days=1)).active(now)
    assert not replace(client, revoked_at=now).active(now)
