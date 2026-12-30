# shared/db/safestream_db/results.py
"""`model_results` repository (implements `safestream_common.inference.ResultRepository`).

`save()` relies on the `(idempotency_key, worker)` unique constraint: the
insert is `ON CONFLICT DO NOTHING`, and when another delivery won the race the
already stored row is returned instead.
"""

import json
from datetime import datetime
from typing import Any

from sqlalchemy import RowMapping, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from safestream_common.schemas import ModelRef, ModelResult, Neighbour, Worker
from safestream_db.settings import DatabaseSettings
from safestream_db.tables import model_results


def result_to_row(
    result: ModelResult, *, source_occurred_at: datetime
) -> dict[str, Any]:
    return {
        "event_id": result.event_id,
        "content_id": result.content_id,
        "source_event_id": result.source_event_id,
        "idempotency_key": result.idempotency_key,
        "worker": result.worker,
        "model_name": result.model.name,
        "model_version": result.model.version,
        "scores": result.scores,
        "neighbours": (
            [n.model_dump(mode="json") for n in result.neighbours]
            if result.neighbours is not None
            else None
        ),
        "latency_ms": result.latency_ms,
        "source_occurred_at": source_occurred_at,
        "produced_at": result.produced_at,
        "schema_version": result.schema_version,
    }


def row_to_result(row: RowMapping | dict[str, Any]) -> ModelResult:
    neighbours = row["neighbours"]
    return ModelResult(
        event_id=row["event_id"],
        content_id=row["content_id"],
        source_event_id=row["source_event_id"],
        idempotency_key=row["idempotency_key"],
        worker=row["worker"],
        model=ModelRef(name=row["model_name"], version=row["model_version"]),
        produced_at=row["produced_at"],
        latency_ms=row["latency_ms"],
        scores=row["scores"],
        # Strict models only coerce strings to UUIDs in JSON mode.
        neighbours=(
            [Neighbour.model_validate_json(json.dumps(n)) for n in neighbours]
            if neighbours is not None
            else None
        ),
        schema_version=row["schema_version"],
    )


def create_engine(settings: DatabaseSettings) -> AsyncEngine:
    return create_async_engine(
        settings.url(),
        pool_size=settings.pool_size,
        pool_pre_ping=True,
        # Errors are logged; without this they quote the statement's values,
        # and for content_events one of those is somebody's text.
        hide_parameters=True,
        connect_args={"timeout": settings.connect_timeout_s},
    )


class PostgresResultRepository:
    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def find(
        self, idempotency_key: str, worker: Worker
    ) -> ModelResult | None:
        query = select(model_results).where(
            model_results.c.idempotency_key == idempotency_key,
            model_results.c.worker == worker,
        )
        async with self._engine.connect() as conn:
            row = (await conn.execute(query)).mappings().first()
        return row_to_result(row) if row is not None else None

    async def find_all(self, idempotency_key: str) -> dict[Worker, ModelResult]:
        """Every worker's stored result for one content revision."""
        query = select(model_results).where(
            model_results.c.idempotency_key == idempotency_key
        )
        async with self._engine.connect() as conn:
            rows = (await conn.execute(query)).mappings().all()
        results = [row_to_result(row) for row in rows]
        return {r.worker: r for r in results}

    async def save(
        self, result: ModelResult, *, source_occurred_at: datetime
    ) -> tuple[ModelResult, bool]:
        statement = (
            insert(model_results)
            .values(
                **result_to_row(result, source_occurred_at=source_occurred_at)
            )
            .on_conflict_do_nothing(
                constraint="uq_model_results_idempotency_worker"
            )
            .returning(model_results.c.event_id)
        )
        async with self._engine.begin() as conn:
            inserted = (await conn.execute(statement)).first()
        if inserted is not None:
            return result, True
        existing = await self.find(result.idempotency_key, result.worker)
        if (
            existing is None
        ):  # pragma: no cover - the conflicting row cannot vanish
            raise RuntimeError("conflicting model_results row disappeared")
        return existing, False

    async def ping(self) -> bool:
        """Readiness probe."""
        async with self._engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        return True
