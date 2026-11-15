# shared/db/tests/test_db_unit.py
"""Database package logic that needs no server: settings, mapping, revisions."""

from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
from alembic.script import ScriptDirectory
from pydantic import ValidationError
from sqlalchemy import UniqueConstraint
from sqlalchemy.dialects import postgresql

from safestream_common.schemas import (
    ContentEvent,
    ModelRef,
    ModelResult,
    Neighbour,
    utcnow,
)
from safestream_db.cli import alembic_config
from safestream_db.results import (
    PostgresResultRepository,
    result_to_row,
    row_to_result,
)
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
    assert "p@ss:/word" not in url.render_as_string(hide_password=True)


@pytest.mark.parametrize(
    "name",
    [
        "Worker",
        "1worker",
        pytest.param(
            "a-b",
            marks=pytest.mark.xfail(
                strict=True, reason="role validator accepts an invalid suffix"
            ),
        ),
        pytest.param(
            "x" * 64,
            marks=pytest.mark.xfail(
                strict=True,
                reason="role validator accepts names over 63 characters",
            ),
        ),
        pytest.param(
            "a;drop",
            marks=pytest.mark.xfail(
                strict=True, reason="role validator accepts an invalid suffix"
            ),
        ),
    ],
)
def test_app_role_names_must_be_plain_identifiers(name: str) -> None:
    with pytest.raises(ValidationError):
        AppRoleSettings(app_user=name, app_password="long-enough-password")  # type: ignore[arg-type]


@pytest.mark.parametrize("name", ["worker", "_worker", "a" * 63])
def test_valid_app_role_names_are_accepted(name: str) -> None:
    role = AppRoleSettings(app_user=name, app_password="long-enough-password")
    assert role.app_user == name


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


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="table metadata spells source_occurred_at as source_occured_at",
)
def test_rows_cover_every_column_except_server_defaults() -> None:
    row = result_to_row(make_result(), source_occurred_at=utcnow())
    assert set(row) == {c.name for c in model_results.columns} - {"created_at"}


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="save() targets a different constraint name from table metadata",
)
async def test_save_conflict_target_matches_the_unique_constraint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class Connection:
        statement: Any = None

        async def execute(self, statement: Any) -> Any:
            self.statement = statement
            return self

        def first(self) -> tuple[object]:
            return (object(),)

    class Engine:
        @asynccontextmanager
        async def begin(self) -> Any:
            yield connection

    connection = Connection()
    repository = PostgresResultRepository(Engine())  # type: ignore[arg-type]
    result = make_result()

    # Isolate the conflict target from the separate column-name defect.
    def matching_table_columns(
        result: ModelResult, *, source_occurred_at: datetime
    ) -> dict[str, Any]:
        row = result_to_row(result, source_occurred_at=source_occurred_at)
        row["source_occured_at"] = row.pop("source_occurred_at")
        return row

    monkeypatch.setattr(
        "safestream_db.results.result_to_row", matching_table_columns
    )

    stored, created = await repository.save(result, source_occurred_at=utcnow())

    assert (stored, created) == (result, True)
    [unique] = [
        constraint
        for constraint in model_results.constraints
        if isinstance(constraint, UniqueConstraint)
    ]
    sql = str(connection.statement.compile(dialect=postgresql.dialect()))
    assert f"ON CONFLICT ON CONSTRAINT {unique.name} DO NOTHING" in sql


def test_revision_history_is_linear_with_a_single_head() -> None:
    scripts = ScriptDirectory.from_config(alembic_config())
    heads = scripts.get_heads()
    revisions = list(scripts.walk_revisions())

    assert len(heads) == 1
    assert revisions
    assert revisions[0].revision == heads[0]
    assert all(
        not isinstance(revision.down_revision, tuple) for revision in revisions
    )
    assert revisions[-1].down_revision is None
    assert all(
        newer.down_revision == older.revision
        for newer, older in zip(revisions, revisions[1:], strict=False)
    )


def test_every_table_has_explicit_app_privileges() -> None:
    assert set(APP_PRIVILEGES) == set(metadata.tables)
    assert all(set(p) == {"SELECT", "INSERT"} for p in APP_PRIVILEGES.values())
