# shared/db/tests/test_db_unit.py
"""
Database package logic that needs no server: settings, mapping, revisions.
"""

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
from safestream_db.roles import APP_PRIVILEGES
from safestream_db.settings import AppRoleSettings, DatabaseSettings
from safestream_db.tables import metadata, model_results


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    import os

    for name in list(os.environ):
        if name.startswith("POSTGRES_"):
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


@pytest.mark.parametrize(
    "name", ["Worker", "1worker", "a-b", "x" * 64, "a;drop"]
)
def test_app_role_names_must_be_plain_identifiers(name: str) -> None:
    with pytest.raises(ValidationError):
        AppRoleSettings(app_user=name, app_password="long-enough-password")  # type: ignore[arg-type]


def test_app_role_password_has_a_minimum_length() -> None:
    with pytest.raises(ValidationError):
        AppRoleSettings(app_user="safestream_app", app_password="short")  # type: ignore[arg-type]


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
    assert scripts.get_heads() == ["0002"]
    assert [r.revision for r in scripts.walk_revisions()] == ["0002", "0001"]


def test_every_table_has_explicit_app_privileges() -> None:
    assert set(APP_PRIVILEGES) == set(metadata.tables)
    # Audit tables are insert-only; only the join's working state is mutable.
    for table, privileges in APP_PRIVILEGES.items():
        mutable = "UPDATE" in privileges or "DELETE" in privileges
        assert mutable == (table == "pending_decisions"), table
        assert "TRUNCATE" not in privileges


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
