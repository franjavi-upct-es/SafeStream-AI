# services/mlops-worker/tests/test_mlops_monitor.py
import random
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError

from mlops_worker.config import MlopsSettings
from mlops_worker.monitor import Monitor, review_thresholds
from safestream_db.mlops import Baseline, Report, Samples, ServedModel

NOW = datetime(2026, 12, 26, 12, tzinfo=UTC)
MODEL = ServedModel("nlp", "toxic-bert", "v1")
POLICY = {
    "thresholds": {"review": 0.35, "block": 0.75},
    "category_thresholds": {"threat": {"review": 0.25, "block": 0.6}},
}


class FakeRepository:
    def __init__(self) -> None:
        # (produced_at, score) in time order
        self.results: list[tuple[datetime, float]] = []
        self.frozen: dict[str, Baseline] = {}
        self.labelled: list[tuple[dict[str, float], dict[str, int]]] = []
        self.verdicts: list[tuple[str, dict[str, int]]] = []
        self.policy: tuple[str, dict[str, Any]] | None = ("p1", POLICY)
        self.reports: list[Report] = []

    def add(self, n: int, mean: float, start: datetime) -> None:
        rng = random.Random(len(self.results))
        self.results += [
            (start + timedelta(seconds=i), rng.gauss(mean, 0.05))
            for i in range(n)
        ]

    async def served_since(self, since: datetime) -> list[ServedModel]:
        return [MODEL] if any(t >= since for t, _ in self.results) else []

    async def samples(
        self, model: ServedModel, *, after: datetime, limit: int, newest: bool
    ) -> Samples:
        rows = [r for r in self.results if r[0] > after]
        rows = rows[-limit:] if newest else rows[:limit]
        return Samples(
            features={"score:toxic": [s for _, s in rows]} if rows else {},
            first_at=rows[0][0] if rows else None,
            last_at=rows[-1][0] if rows else None,
            size=len(rows),
        )

    async def baselines(self, model: ServedModel) -> dict[str, Baseline]:
        return dict(self.frozen)

    async def save_baselines(
        self, model: ServedModel, samples: Samples
    ) -> None:
        assert samples.last_at is not None
        for feature, values in samples.features.items():
            self.frozen.setdefault(feature, Baseline(values, samples.last_at))

    async def labelled_scores(
        self, model: ServedModel, *, since: datetime, limit: int
    ) -> list[tuple[dict[str, float], dict[str, int]]]:
        return self.labelled[:limit]

    async def labelled_verdicts(
        self, policy_version: str, *, since: datetime, limit: int
    ) -> list[tuple[str, dict[str, int]]]:
        return self.verdicts[:limit]

    async def current_policy(self) -> tuple[str, dict[str, Any]] | None:
        return self.policy

    async def save_report(self, report: Report) -> UUID:
        self.reports.append(report)
        return uuid4()


SETTINGS = MlopsSettings(
    http_port=8080,
    baseline_size=500,
    min_samples=200,
    min_labelled=50,
    window_minutes=24 * 60,
)


def monitor(repository: FakeRepository) -> Monitor:
    return Monitor(repository, SETTINGS, clock=lambda: NOW)


async def test_nothing_is_judged_before_the_baseline_exists() -> None:
    repo = FakeRepository()
    repo.add(499, 0.2, NOW - timedelta(hours=3))
    [report] = await monitor(repo).run_once()
    assert report.recommendation == "none"
    assert report.reasons == ["still collecting the baseline"]
    assert report.drift == [] and repo.frozen == {}


async def test_the_baseline_is_frozen_once_and_never_compared_with_itself() -> (
    None
):
    repo = FakeRepository()
    repo.add(600, 0.2, NOW - timedelta(hours=5))
    [report] = await monitor(repo).run_once()
    # 100 results are newer than the baseline: too few to compare.
    assert len(repo.frozen["score:toxic"].samples) == 500
    assert report.drift == [] and report.reasons == []

    frozen = repo.frozen["score:toxic"]
    repo.add(300, 0.6, NOW - timedelta(hours=1))
    [report] = await monitor(repo).run_once()
    assert repo.frozen["score:toxic"] is frozen
    assert report.recommendation == "retrain"
    [drift] = report.drift
    assert drift["feature"] == "score:toxic"
    assert drift["status"] == "major" and drift["psi"] > 0.25


async def test_a_steady_model_raises_no_flag() -> None:
    repo = FakeRepository()
    repo.add(1000, 0.2, NOW - timedelta(hours=5))
    [report] = await monitor(repo).run_once()
    assert report.recommendation == "none"
    assert report.drift[0]["status"] == "stable"


async def test_poor_quality_recommends_retraining() -> None:
    repo = FakeRepository()
    repo.add(10, 0.2, NOW - timedelta(hours=1))
    repo.labelled = [({"toxic": 0.1}, {"toxic": 1})] * 40
    repo.labelled += [({"toxic": 0.9}, {"toxic": 1})] * 10
    repo.verdicts = [("allow", {"toxic": 1})] * 60
    model, pipeline = await monitor(repo).run_once()
    assert model.recommendation == "retrain"
    assert model.evaluation["labelled"] == 50
    assert model.evaluation["toxic"]["recall"] == 0.2
    # The final verdict is never blamed on a model alone.
    assert pipeline.worker == "pipeline"
    assert pipeline.model_version == "p1"
    assert pipeline.recommendation == "investigate"
    assert repo.reports == [model, pipeline]


async def test_an_idle_stack_produces_no_reports() -> None:
    repo = FakeRepository()
    repo.policy = None
    assert await monitor(repo).run_once() == []


def test_thresholds_come_from_the_stored_policy() -> None:
    assert review_thresholds(POLICY) == ({"threat": 0.25}, 0.35)


def test_settings_reject_windows_that_can_never_be_judged() -> None:
    with pytest.raises(ValidationError, match="BASELINE_SIZE"):
        MlopsSettings(http_port=1, baseline_size=100, min_samples=200)
    with pytest.raises(ValidationError, match="MAX_SAMPLES"):
        MlopsSettings(http_port=1, max_samples=100, min_samples=200)
