# ml/tests/test_confusion.py
import pytest

from safestream_ml.evaluation.confusion_matrix import (
    ANY,
    Confusion,
    recommend,
    score_confusion,
    verdict_confusion,
)
from safestream_ml.evaluation.drift import DriftStatus, FeatureDrift


def test_scores_are_flagged_at_each_category_threshold() -> None:
    rows = [
        ({"toxic": 0.35, "threat": 0.10}, {"toxic": 1, "threat": 0}),  # hit
        ({"toxic": 0.34, "threat": 0.10}, {"toxic": 1, "threat": 0}),  # miss
        (
            {"toxic": 0.10, "threat": 0.25},
            {"toxic": 0, "threat": 0},
        ),  # false alarm
        ({"toxic": 0.10, "threat": 0.10}, {"toxic": 0, "threat": 0}),
        ({"nsfw": 0.99}, {"toxic": 1}),  # nothing in common: skipped
    ]
    out = score_confusion(rows, {"threat": 0.25}, 0.35)
    assert set(out) == {"toxic", "threat", ANY}
    assert out["toxic"].counts() == {"tp": 1, "fp": 0, "fn": 1, "tn": 2}
    assert out["threat"].counts() == {"tp": 0, "fp": 1, "fn": 0, "tn": 3}
    assert out[ANY].counts() == {"tp": 1, "fp": 1, "fn": 1, "tn": 1}


def test_review_counts_as_flagged_in_verdicts() -> None:
    out = verdict_confusion(
        [("block", {"a": 1}), ("review_required", {"a": 0, "b": 1}),
         ("allow", {"a": 1}), ("allow", {"a": 0})]
    )  # fmt: skip
    assert out.counts() == {"tp": 2, "fp": 0, "fn": 1, "tn": 1}
    assert out.quality() == {"precision": 1.0, "recall": 0.6667, "f1": 0.8}


def test_quality_is_undefined_rather_than_zero_without_evidence() -> None:
    assert Confusion(tn=50).quality() == {
        "precision": None,
        "recall": None,
        "f1": None,
    }


def feature(name: str, status: DriftStatus) -> FeatureDrift:
    return FeatureDrift(name, 0.3, 0.2, 1e-6, 1000, 500, status)


@pytest.mark.parametrize(
    ("drift", "matrix", "expected"),
    [
        ([], None, "none"),
        ([feature("score:toxic", "stable")], None, "none"),
        ([feature("score:toxic", "moderate")], None, "investigate"),
        # What users send changed; the model may still be right about it.
        ([feature("text_length", "major")], None, "investigate"),
        ([feature("score:toxic", "major")], None, "retrain"),
        ([], Confusion(tp=10, fp=80, fn=80, tn=30), "retrain"),
        ([], Confusion(tp=1, fp=8, fn=8, tn=3), "none"),  # too few labels
        ([], Confusion(tp=90, fp=5, fn=5, tn=100), "none"),
    ],
)
def test_recommendations(
    drift: list[FeatureDrift], matrix: Confusion | None, expected: str
) -> None:
    level, reasons = recommend(drift, matrix, min_f1=0.6, min_labelled=100)
    assert level == expected
    assert bool(reasons) == (expected != "none")
