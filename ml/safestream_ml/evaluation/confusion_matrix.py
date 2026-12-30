# ml/safestream_ml/evaluation/confusion_matrix.py
"""Confusion matrices against ground truth, and what to do about them."""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any, Literal

from safestream_ml.evaluation.drift import FeatureDrift

Recommendation = Literal["none", "investigate", "retrain"]
# The verdict over all categories: is the item harmful at all?
ANY = "any"


@dataclass(slots=True)
class Confusion:
    tp: int = 0
    fp: int = 0
    fn: int = 0
    tn: int = 0

    def add(self, *, actual: bool, flagged: bool) -> None:
        if actual:
            if flagged:
                self.tp += 1
            else:
                self.fn += 1
        elif flagged:
            self.fp += 1
        else:
            self.tn += 1

    @property
    def total(self) -> int:
        return self.tp + self.fp + self.fn + self.tn

    @property
    def positives(self) -> int:
        return self.tp + self.fn

    @property
    def precision(self) -> float | None:
        flagged = self.tp + self.fp
        return self.tp / flagged if flagged else None

    @property
    def recall(self) -> float | None:
        return self.tp / self.positives if self.positives else None

    @property
    def f1(self) -> float | None:
        """None without a single harmful or flagged item: nothing to score."""
        denominator = 2 * self.tp + self.fp + self.fn
        return 2 * self.tp / denominator if denominator else None

    def counts(self) -> dict[str, int]:
        return {"tp": self.tp, "fp": self.fp, "fn": self.fn, "tn": self.tn}

    def quality(self) -> dict[str, float | None]:
        return {
            name: round(value, 4) if value is not None else None
            for name, value in (
                ("precision", self.precision),
                ("recall", self.recall),
                ("f1", self.f1),
            )
        }

    def as_dict(self) -> dict[str, Any]:
        return {**self.counts(), **self.quality()}


def score_confusion(
    rows: Iterable[tuple[Mapping[str, float], Mapping[str, int]]],
    threshold_for: Mapping[str, float],
    default_threshold: float,
) -> dict[str, Confusion]:
    """Per-category matrices, plus `any`, for a model's scores.

    An item counts as flagged when its score reaches the policy's *review*
    threshold: from there on it is not allowed automatically. Only categories
    present in both the scores and the labels are compared.
    """
    out: dict[str, Confusion] = {ANY: Confusion()}
    for scores, labels in rows:
        shared = scores.keys() & labels.keys()
        if not shared:
            continue
        flagged = {
            c: scores[c] >= threshold_for.get(c, default_threshold)
            for c in shared
        }
        for category in shared:
            out.setdefault(category, Confusion()).add(
                actual=labels[category] == 1, flagged=flagged[category]
            )
        out[ANY].add(
            actual=any(labels[c] == 1 for c in shared),
            flagged=any(flagged.values()),
        )
    return out


def verdict_confusion(
    rows: Iterable[tuple[str, Mapping[str, int]]],
) -> Confusion:
    """The whole pipeline: anything but `allow` counts as flagged."""
    out = Confusion()
    for decision, labels in rows:
        out.add(
            actual=any(v == 1 for v in labels.values()),
            flagged=decision != "allow",
        )
    return out


def recommend(
    drift: Iterable[FeatureDrift],
    overall: Confusion | None,
    *,
    min_f1: float,
    min_labelled: int,
) -> tuple[Recommendation, list[str]]:
    """Turn the evidence into one of three answers, with its reasons.

    Retrain when the model's own scores moved a lot, or when labels show it
    performs below the floor. Investigate when the movement is smaller or only
    the input changed: the model may well still be right.
    """
    level: Recommendation = "none"
    reasons: list[str] = []
    for item in drift:
        if item.status == "stable":
            continue
        reasons.append(
            f"{item.feature}: {item.status} drift "
            f"(PSI {item.psi:.2f}, p {item.p_value:.1g})"
        )
        if item.status == "major" and not item.is_input:
            level = "retrain"
        elif level == "none":
            level = "investigate"
    if overall is not None and overall.total >= min_labelled:
        f1 = overall.f1
        if f1 is not None and f1 < min_f1:
            level = "retrain"
            reasons.append(
                f"F1 {f1:.2f} is below {min_f1:.2f} "
                f"on {overall.total} labelled items"
            )
    return level, reasons
