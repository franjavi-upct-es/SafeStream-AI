# services/mlops-worker/mlops_worker/monitor.py
"""Check every served model for drift and quality (ADR-0021).

One run, per model version seen in the window:

1. **Baseline.** The first `baseline_size` results of the version are frozen
   as "normal". Until they exist the model is `collecting`.
2. **Drift.** Newer results are compared with the baseline, feature by
   feature: each category's scores and, for text, the input length.
3. **Quality.** Where ground truth exists, scores are turned into flags with
   the policy's review thresholds and counted into confusion matrices.
4. **Recommendation.** none / investigate / retrain, with reasons, stored in
   `model_reports` and exported as metrics. Acting on it is a person's job.

A last report, worker `pipeline`, scores the final verdicts of the current
policy version the same way.
"""

from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol
from uuid import UUID

from mlops_worker.config import MlopsSettings
from safestream_common import metrics
from safestream_common.logging import get_logger
from safestream_common.schemas import utcnow
from safestream_db.mlops import Baseline, Report, Samples, ServedModel
from safestream_ml.evaluation.confusion_matrix import (
    ANY,
    Confusion,
    recommend,
    score_confusion,
    verdict_confusion,
)
from safestream_ml.evaluation.drift import FeatureDrift, compare

_log = get_logger(__name__)
_LEVEL = {"none": 0, "investigate": 1, "retrain": 2}
_BEGINNING = datetime(1970, 1, 1, tzinfo=UTC)


class Repository(Protocol):
    async def served_since(self, since: datetime) -> list[ServedModel]: ...

    async def samples(
        self, model: ServedModel, *, after: datetime, limit: int, newest: bool
    ) -> Samples: ...

    async def baselines(self, model: ServedModel) -> dict[str, Baseline]: ...

    async def save_baselines(
        self, model: ServedModel, samples: Samples
    ) -> None: ...

    async def labelled_scores(
        self, model: ServedModel, *, since: datetime, limit: int
    ) -> list[tuple[dict[str, float], dict[str, int]]]: ...

    async def labelled_verdicts(
        self, policy_version: str, *, since: datetime, limit: int
    ) -> list[tuple[str, dict[str, int]]]: ...

    async def current_policy(self) -> tuple[str, dict[str, Any]] | None: ...

    async def save_report(self, report: Report) -> UUID: ...


def review_thresholds(
    policy: Mapping[str, Any],
) -> tuple[dict[str, float], float]:
    """(per-category, default) review thresholds of a stored policy."""
    per_category = {
        category: float(bands["review"])
        for category, bands in (policy.get("category_thresholds") or {}).items()
    }
    return per_category, float(policy["thresholds"]["review"])


class Monitor:
    def __init__(
        self,
        repository: Repository,
        settings: MlopsSettings,
        *,
        clock: Callable[[], datetime] = utcnow,
    ) -> None:
        self._repository = repository
        self._settings = settings
        self._clock = clock
        self.last_run: dict[str, Any] | None = None

    async def run_once(self) -> list[Report]:
        now = self._clock()
        since = now - timedelta(minutes=self._settings.window_minutes)
        policy = await self._repository.current_policy()
        reports = [
            await self._check_model(model, policy, since, now)
            for model in await self._repository.served_since(since)
        ]
        if policy is not None:
            pipeline = await self._check_pipeline(policy[0], since, now)
            if pipeline is not None:
                reports.append(pipeline)
        for report in reports:
            await self._repository.save_report(report)
            metrics.recommendation(
                report.worker,
                report.model_version,
                _LEVEL[report.recommendation],
            )
            _log.info(
                "model_checked",
                worker=report.worker,
                model_version=report.model_version,
                recommendation=report.recommendation,
                reasons=list(report.reasons),
            )
        self.last_run = {
            "at": now.isoformat(),
            "reports": {
                f"{r.worker}:{r.model_version}": r.recommendation
                for r in reports
            },
        }
        return reports

    async def _check_model(
        self,
        model: ServedModel,
        policy: tuple[str, dict[str, Any]] | None,
        since: datetime,
        now: datetime,
    ) -> Report:
        s = self._settings
        drift = await self._drift(model, since)
        matrices: dict[str, Confusion] = {}
        if policy is not None:
            per_category, default = review_thresholds(policy[1])
            matrices = score_confusion(
                await self._repository.labelled_scores(
                    model, since=since, limit=s.max_samples
                ),
                per_category,
                default,
            )
        overall = matrices.get(ANY)
        level, reasons = recommend(
            drift or (),
            overall,
            min_f1=s.min_f1,
            min_labelled=s.min_labelled,
        )
        for item in drift or ():
            metrics.drift(
                model.worker,
                model.version,
                item.feature,
                psi=item.psi,
                ks=item.ks,
            )
        if drift is None:
            reasons.append("still collecting the baseline")
        return Report(
            worker=model.worker,
            model_name=model.name,
            model_version=model.version,
            window_start=since,
            window_end=now,
            recommendation=level,
            reasons=reasons,
            drift=[asdict(d) for d in drift or ()],
            evaluation=_evaluation(model, matrices),
        )

    async def _drift(
        self, model: ServedModel, since: datetime
    ) -> list[FeatureDrift] | None:
        """None while the baseline is still being collected."""
        s = self._settings
        baselines = await self._repository.baselines(model)
        if not baselines:
            first = await self._repository.samples(
                model, after=_BEGINNING, limit=s.baseline_size, newest=False
            )
            if first.size < s.baseline_size:
                return None
            await self._repository.save_baselines(model, first)
            baselines = await self._repository.baselines(model)
        # Only results newer than the baseline: comparing it with itself
        # would hide the start of any drift.
        frozen_at = max(b.window_end for b in baselines.values())
        current = await self._repository.samples(
            model,
            after=max(since, frozen_at),
            limit=s.max_samples,
            newest=True,
        )
        return [
            compare(feature, baseline.samples, current.features[feature])
            for feature, baseline in sorted(baselines.items())
            if len(current.features.get(feature, ())) >= s.min_samples
            and len(baseline.samples) >= s.min_samples
        ]

    async def _check_pipeline(
        self, policy_version: str, since: datetime, now: datetime
    ) -> Report | None:
        """The verdicts users actually got, against ground truth."""
        s = self._settings
        rows = await self._repository.labelled_verdicts(
            policy_version, since=since, limit=s.max_samples
        )
        if not rows:
            return None
        matrix = verdict_confusion(rows)
        metrics.evaluation(
            "pipeline", policy_version, ANY, matrix.counts(), matrix.quality()
        )
        # Weak verdicts can come from the policy as much as from a model, so
        # the pipeline is never told to retrain, only to be looked at.
        level: str = "none"
        reasons: Sequence[str] = ()
        f1 = matrix.f1
        if matrix.total >= s.min_labelled and f1 is not None and f1 < s.min_f1:
            level = "investigate"
            reasons = [
                f"F1 {f1:.2f} is below {s.min_f1:.2f} "
                f"on {matrix.total} labelled verdicts"
            ]
        return Report(
            worker="pipeline",
            model_name="policy",
            model_version=policy_version,
            window_start=since,
            window_end=now,
            recommendation=level,
            reasons=reasons,
            drift=[],
            evaluation={"labelled": matrix.total, ANY: matrix.as_dict()},
        )


def _evaluation(
    model: ServedModel, matrices: Mapping[str, Confusion]
) -> dict[str, Any]:
    overall = matrices.get(ANY)
    if overall is None or overall.total == 0:
        return {"labelled": 0}
    for category, matrix in matrices.items():
        metrics.evaluation(
            model.worker,
            model.version,
            category,
            matrix.counts(),
            matrix.quality(),
        )
    return {
        "labelled": overall.total,
        **{c: m.as_dict() for c, m in sorted(matrices.items())},
    }
