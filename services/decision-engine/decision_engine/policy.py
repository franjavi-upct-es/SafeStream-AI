# services/decision-engine/decision_engine/policy.py
"""The moderation policy and the pure decision function (ADR-0015).

`decide()` has no I/O and no clock: given the policy, the model results and
the set of missing workers, it always returns the same outcome. The engine
stores those inputs with every decision, so any verdict can be recomputed
and checked (`reproduce()` in decision_engine.engine).
"""

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, Self

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

from safestream_common.schemas import (
    ContentType,
    DecisionValue,
    ModelResult,
    Neighbour,
    Worker,
)

SEVERITY: dict[DecisionValue, int] = {
    "allow": 0,
    "review_required": 1,
    "block": 2,
}
_CATEGORY = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
Reason = Literal["threshold", "semantic_override", "incomplete_results"]


class Bands(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    review: float = Field(ge=0.0, le=1.0)
    block: float = Field(ge=0.0, le=1.0)

    @model_validator(mode="after")
    def _ordered(self) -> Self:
        if self.review > self.block:
            raise ValueError(
                "review threshold must not exceed block threshold"
            )
        return self

    def band(self, score: float) -> DecisionValue:
        if score >= self.block:
            return "block"
        if score >= self.review:
            return "review_required"
        return "allow"


class SemanticOverride(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    enabled: bool = True
    min_similarity: float = Field(gt=0.0, le=1.0)
    block_categories: list[str] = Field(default_factory=list)


class Policy(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    version: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
    required_workers: dict[ContentType, list[Worker]]
    result_timeout_ms: int = Field(ge=100, le=600_000)
    thresholds: Bands
    category_thresholds: dict[str, Bands] = Field(default_factory=dict)
    semantic_override: SemanticOverride

    @model_validator(mode="after")
    def _check(self) -> Self:
        for content_type in ("text", "image"):
            workers = self.required_workers.get(content_type)
            if not workers:
                raise ValueError(
                    f"required_workers.{content_type} must list at least one "
                    "worker"
                )
            if len(set(workers)) != len(workers):
                raise ValueError(
                    f"required_workers.{content_type} has duplicates"
                )
        names = [
            *self.category_thresholds,
            *self.semantic_override.block_categories,
        ]
        bad = [n for n in names if not _CATEGORY.match(n)]
        if bad:
            raise ValueError(f"category names must be snake_case: {bad}")
        return self

    def bands_for(self, category: str) -> Bands:
        return self.category_thresholds.get(category, self.thresholds)

    def content_sha256(self) -> str:
        """Hash of the canonical JSON form: comments and formatting do
        not count."""
        canonical = json.dumps(
            self.model_dump(mode="json"), sort_keys=True, separators=(",", ":")
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def load_policy(path: Path) -> Policy:
    with path.open(encoding="utf-8") as handle:
        return Policy.model_validate(yaml.safe_load(handle) or {})


def content_type_of(worker: Worker) -> ContentType:
    """Which content a worker scores (lets a result arrive before its
    event)."""
    return "image" if worker == "cv" else "text"


# -- the decision -------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class SemanticMatchOutcome:
    neighbour: Neighbour
    decision: DecisionValue


@dataclass(frozen=True, slots=True)
class Outcome:
    decision: DecisionValue
    reason: Reason
    category: str | None
    score: float | None
    scores: dict[str, float]
    thresholds: Bands
    semantic_match: Neighbour | None
    missing_workers: list[Worker]


def merge_scores(results: Mapping[Worker, ModelResult]) -> dict[str, float]:
    """Union of every worker's scores; the highest wins on a shared
    category."""
    merged: dict[str, float] = {}
    for worker in sorted(results):
        for category, score in (results[worker].scores or {}).items():
            merged[category] = max(score, merged.get(category, 0.0))
    return dict(sorted(merged.items()))


def _threshold_decision(
    policy: Policy, scores: Mapping[str, float]
) -> tuple[DecisionValue, str | None, float | None, Bands]:
    """Most severe band; ties broken by score, then by name (deterministic)."""
    best: tuple[int, float, str] | None = None
    for category, score in scores.items():
        severity = SEVERITY[policy.bands_for(category).band(score)]
        candidate = (severity, score, category)
        if (
            best is None
            or candidate[:2] > best[:2]
            or (candidate[:2] == best[:2] and category < best[2])
        ):
            best = candidate
    if best is None:
        return "allow", None, None, policy.thresholds
    _, score, category = best
    bands = policy.bands_for(category)
    return bands.band(score), category, score, bands


def _semantic_escalation(
    policy: Policy, neighbours: list[Neighbour]
) -> SemanticMatchOutcome | None:
    rule = policy.semantic_override
    if not rule.enabled:
        return None
    best: tuple[int, float, str] | None = None
    chosen: SemanticMatchOutcome | None = None
    for neighbour in neighbours:
        if (
            neighbour.similarity < rule.min_similarity
            or neighbour.decision == "allow"
        ):
            continue
        escalated: DecisionValue = (
            "block"
            if neighbour.decision == "block"
            and neighbour.category in rule.block_categories
            else "review_required"
        )
        key = (
            SEVERITY[escalated],
            neighbour.similarity,
            str(neighbour.content_id),
        )
        if (
            best is None
            or key[:2] > best[:2]
            or (key[:2] == best[:2] and key[2] < best[2])
        ):
            best, chosen = key, SemanticMatchOutcome(neighbour, escalated)
    return chosen


def decide(
    policy: Policy,
    results: Mapping[Worker, ModelResult],
    missing: set[Worker] | frozenset[Worker],
) -> Outcome:
    """The verdict for one content revision.

    * Missing required results => `review_required` / `incomplete_results`
      (ARCHITECTURE.md section 5); available scores are still recorded.
    * Otherwise the score bands decide, and a sufficiently similar,
      already-sanctioned neighbour may escalate (never lower) the verdict.
    """
    scores = merge_scores(results)
    decision, category, score, bands = _threshold_decision(policy, scores)
    missing_workers = sorted(missing)

    if missing_workers:
        return Outcome(
            decision="review_required",
            reason="incomplete_results",
            category=category,
            score=score,
            scores=scores,
            thresholds=bands,
            semantic_match=None,
            missing_workers=missing_workers,
        )

    neighbours = [n for r in results.values() for n in (r.neighbours or [])]
    escalation = _semantic_escalation(policy, neighbours)
    if (
        escalation is not None
        and SEVERITY[escalation.decision] > SEVERITY[decision]
    ):
        return Outcome(
            decision=escalation.decision,
            reason="semantic_override",
            category=category,
            score=score,
            scores=scores,
            thresholds=bands,
            semantic_match=escalation.neighbour,
            missing_workers=[],
        )
    return Outcome(
        decision=decision,
        reason="threshold",
        category=category,
        score=score,
        scores=scores,
        thresholds=bands,
        semantic_match=None,
        missing_workers=[],
    )
