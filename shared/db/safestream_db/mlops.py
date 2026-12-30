# shared/db/safestream_db/mlops.py
"""Repositories for model lineage, evaluation, drift and retention.

* `register_model`        -- each inference worker, before it consumes
* `GroundTruthRepository` -- mlops-worker, from content.ground_truth
* `MonitorRepository`     -- mlops-worker: samples in, reports out
* `latest_reports` / `served_models` -- the gateway's MLOps view
"""

import json
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol
from uuid import UUID, uuid4

from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

from safestream_common.retry import RetryPolicy, retry_async
from safestream_common.schemas import GroundTruth
from safestream_db.tables import (
    drift_baselines,
    ground_truth,
    model_reports,
    model_versions,
)

# -- lineage ------------------------------------------------------------------


class ModelConflict(Exception):
    """A model version is already registered with a different specification."""


async def register_model(
    engine: AsyncEngine,
    *,
    worker: str,
    name: str,
    version: str,
    spec_sha256: str,
    spec: Mapping[str, Any],
) -> bool:
    """Record what `version` stands for; True when it was new.

    Raises `ModelConflict` if the same version was registered with another
    specification: results already stored under it would become ambiguous.
    """
    key = (
        model_versions.c.worker == worker,
        model_versions.c.name == name,
        model_versions.c.version == version,
    )
    async with engine.begin() as conn:
        created = (
            await conn.execute(
                insert(model_versions)
                .values(
                    worker=worker,
                    name=name,
                    version=version,
                    uri=spec["uri"],
                    revision=spec.get("revision"),
                    task=spec["task"],
                    spec_sha256=spec_sha256,
                    spec=dict(spec),
                )
                .on_conflict_do_nothing()
                .returning(model_versions.c.version)
            )
        ).first() is not None
        stored = await conn.scalar(
            select(model_versions.c.spec_sha256).where(*key)
        )
    if stored != spec_sha256:
        raise ModelConflict(
            f"{worker} model {name!r} version {version!r} was already served "
            "with a different entry in models.yaml; give the changed entry a "
            "new `version`"
        )
    return created


class ModelIdentity(Protocol):
    """What `safestream_ml.config.ModelSpec` offers, without importing it."""

    @property
    def name(self) -> str: ...

    @property
    def model_version(self) -> str: ...

    def identity(self) -> tuple[str, dict[str, Any]]: ...


def model_registration(
    engine: AsyncEngine | None, worker: str, spec: ModelIdentity
) -> Callable[[], Awaitable[None]] | None:
    """The step an inference worker runs before consuming.

    None without a database, which only happens in unit tests. Connection
    errors are retried; a `ModelConflict` is not.
    """
    if engine is None:
        return None

    async def register() -> None:
        sha256, document = spec.identity()
        await retry_async(
            "model register",
            lambda: register_model(
                engine,
                worker=worker,
                name=spec.name,
                version=spec.model_version,
                spec_sha256=sha256,
                spec=document,
            ),
            policy=RetryPolicy(attempts=10, base_delay_s=0.5, max_delay_s=5.0),
            retry_on=(OSError, DBAPIError),
        )

    return register


# -- ground truth -------------------------------------------------------------


class GroundTruthRepository:
    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def save(self, event: GroundTruth) -> bool:
        """Insert unless this event was already stored (redelivery)."""
        statement = (
            insert(ground_truth)
            .values(
                event_id=event.event_id,
                content_id=event.content_id,
                source=event.source,
                taxonomy=event.taxonomy,
                labels=dict(event.labels),
                occurred_at=event.occurred_at,
                schema_version=event.schema_version,
            )
            .on_conflict_do_nothing(index_elements=["event_id"])
            .returning(ground_truth.c.event_id)
        )
        async with self._engine.begin() as conn:
            return (await conn.execute(statement)).first() is not None


# -- monitoring ---------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ServedModel:
    worker: str
    name: str
    version: str


@dataclass(frozen=True, slots=True)
class Baseline:
    samples: list[float]
    window_end: datetime


@dataclass(frozen=True, slots=True)
class Samples:
    """Values per feature, and the period they were produced in."""

    features: dict[str, list[float]]
    first_at: datetime | None
    last_at: datetime | None
    size: int


@dataclass(frozen=True, slots=True)
class Report:
    worker: str
    model_name: str
    model_version: str
    window_start: datetime
    window_end: datetime
    recommendation: str
    reasons: Sequence[str]
    drift: Sequence[Mapping[str, Any]]
    evaluation: Mapping[str, Any]


_SERVED = text(
    """
    SELECT DISTINCT worker, model_name, model_version FROM model_results
    WHERE worker IN ('nlp', 'cv') AND produced_at >= :since
    ORDER BY worker, model_name, model_version
    """
)
# `newest` picks which end of the period wins when it holds more than :limit.
_RESULTS = """
    SELECT m.produced_at, m.scores, c.text_length
    FROM model_results m
    LEFT JOIN content_events c USING (idempotency_key)
    WHERE m.worker = :worker AND m.model_version = :version
      AND m.produced_at > :after
    ORDER BY m.produced_at {order} LIMIT :limit
"""
_LABELLED_SCORES = text(
    """
    SELECT m.scores, g.labels
    FROM model_results m
    CROSS JOIN LATERAL (
        SELECT labels FROM ground_truth g
        WHERE g.content_id = m.content_id
        ORDER BY g.occurred_at DESC, g.event_id DESC LIMIT 1
    ) g
    WHERE m.worker = :worker AND m.model_version = :version
      AND m.produced_at >= :since
    ORDER BY m.produced_at DESC LIMIT :limit
    """
)
_LABELLED_VERDICTS = text(
    """
    SELECT d.decision, g.labels
    FROM decisions d
    CROSS JOIN LATERAL (
        SELECT labels FROM ground_truth g
        WHERE g.content_id = d.content_id
        ORDER BY g.occurred_at DESC, g.event_id DESC LIMIT 1
    ) g
    WHERE d.policy_version = :version AND d.decided_at >= :since
    ORDER BY d.decided_at DESC LIMIT :limit
    """
)
_POLICY = text(
    """
    SELECT p.version, p.policy FROM policy_versions p
    ORDER BY p.registered_at DESC LIMIT 1
    """
)


class MonitorRepository:
    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def ping(self) -> bool:
        try:
            async with self._engine.connect() as conn:
                await conn.execute(text("SELECT 1"))
        except Exception:
            return False
        return True

    async def served_since(self, since: datetime) -> list[ServedModel]:
        async with self._engine.connect() as conn:
            rows = (await conn.execute(_SERVED, {"since": since})).all()
        return [ServedModel(*row) for row in rows]

    async def samples(
        self,
        model: ServedModel,
        *,
        after: datetime,
        limit: int,
        newest: bool,
    ) -> Samples:
        """Scores per category (`score:toxic`) and, for text, `text_length`."""
        query = text(_RESULTS.format(order="DESC" if newest else "ASC"))
        async with self._engine.connect() as conn:
            rows = (
                await conn.execute(
                    query,
                    {
                        "worker": model.worker,
                        "version": model.version,
                        "after": after,
                        "limit": limit,
                    },
                )
            ).all()
        features: dict[str, list[float]] = {}
        for _, scores, length in rows:
            for category, score in (scores or {}).items():
                features.setdefault(f"score:{category}", []).append(
                    float(score)
                )
            if length is not None:
                features.setdefault("text_length", []).append(float(length))
        times = [row[0] for row in rows]
        return Samples(
            features=features,
            first_at=min(times, default=None),
            last_at=max(times, default=None),
            size=len(rows),
        )

    async def baselines(self, model: ServedModel) -> dict[str, Baseline]:
        query = select(drift_baselines).where(
            drift_baselines.c.worker == model.worker,
            drift_baselines.c.model_version == model.version,
        )
        async with self._engine.connect() as conn:
            rows = (await conn.execute(query)).mappings().all()
        return {
            r["feature"]: Baseline(list(r["samples"]), r["window_end"])
            for r in rows
        }

    async def save_baselines(
        self, model: ServedModel, samples: Samples
    ) -> None:
        """Freeze `samples` as the baseline; an existing one always wins."""
        rows = [
            {
                "worker": model.worker,
                "model_version": model.version,
                "feature": feature,
                "samples": values,
                "window_start": samples.first_at,
                "window_end": samples.last_at,
            }
            for feature, values in samples.features.items()
        ]
        if not rows:
            return
        async with self._engine.begin() as conn:
            await conn.execute(
                insert(drift_baselines).on_conflict_do_nothing(), rows
            )

    async def labelled_scores(
        self, model: ServedModel, *, since: datetime, limit: int
    ) -> list[tuple[dict[str, float], dict[str, int]]]:
        async with self._engine.connect() as conn:
            rows = await conn.execute(
                _LABELLED_SCORES,
                {
                    "worker": model.worker,
                    "version": model.version,
                    "since": since,
                    "limit": limit,
                },
            )
            return [(row[0], row[1]) for row in rows]

    async def labelled_verdicts(
        self, policy_version: str, *, since: datetime, limit: int
    ) -> list[tuple[str, dict[str, int]]]:
        async with self._engine.connect() as conn:
            rows = await conn.execute(
                _LABELLED_VERDICTS,
                {"version": policy_version, "since": since, "limit": limit},
            )
            return [(row[0], row[1]) for row in rows]

    async def current_policy(self) -> tuple[str, dict[str, Any]] | None:
        async with self._engine.connect() as conn:
            row = (await conn.execute(_POLICY)).first()
        return (row[0], row[1]) if row is not None else None

    async def save_report(self, report: Report) -> UUID:
        ident = uuid4()
        async with self._engine.begin() as conn:
            await conn.execute(
                model_reports.insert().values(
                    id=ident,
                    worker=report.worker,
                    model_name=report.model_name,
                    model_version=report.model_version,
                    window_start=report.window_start,
                    window_end=report.window_end,
                    recommendation=report.recommendation,
                    reasons=list(report.reasons),
                    drift=[dict(d) for d in report.drift],
                    evaluation=dict(report.evaluation),
                )
            )
        return ident

    async def purge_expired(self) -> tuple[int, int]:
        """(content rows deleted, reviews anonymised); see migration 0004."""
        async with self._engine.begin() as conn:
            row = (
                await conn.execute(text("SELECT * FROM purge_expired()"))
            ).one()
        return int(row[0]), int(row[1])


# -- the gateway's view -------------------------------------------------------

_LATEST = text(
    """
    SELECT DISTINCT ON (worker, model_name, model_version)
           worker, model_name, model_version, window_start, window_end,
           recommendation, reasons, drift, evaluation, created_at
    FROM model_reports
    WHERE created_at >= now() - make_interval(mins => :minutes)
    ORDER BY worker, model_name, model_version, created_at DESC
    """
)
_MODELS = text(
    """
    SELECT worker, name, version, uri, revision, first_served_at
    FROM model_versions ORDER BY first_served_at DESC, worker LIMIT 50
    """
)


async def model_health(
    engine: AsyncEngine, *, window_minutes: int
) -> dict[str, Any]:
    """Latest report per model, and the lineage of what has been served."""
    async with engine.connect() as conn:
        reports = (
            (await conn.execute(_LATEST, {"minutes": window_minutes}))
            .mappings()
            .all()
        )
        models = (await conn.execute(_MODELS)).mappings().all()
    return json.loads(  # type: ignore[no-any-return]
        json.dumps(
            {
                "reports": [dict(r) for r in reports],
                "models": [dict(m) for m in models],
            },
            default=lambda v: v.isoformat(),
        )
    )
