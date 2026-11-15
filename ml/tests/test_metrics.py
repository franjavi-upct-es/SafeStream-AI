# ml/tests/test_metrics.py
"""ROC-AUC (with ties) and threshold metrics against hand-computed values."""

import pytest

from safestream_ml.evaluation.metrics import (
    multilabel_report,
    precision_recall_at,
    roc_auc,
)


def test_perfect_and_inverted_rankings() -> None:
    assert roc_auc([0, 0, 1, 1], [0.1, 0.2, 0.8, 0.9]) == 1.0
    assert roc_auc([1, 1, 0, 0], [0.1, 0.2, 0.8, 0.9]) == 0.0


def test_known_value_with_ties() -> None:
    # sklearn.metrics.roc_auc_score([0, 0, 1, 1], [0.1, 0.4, 0.35, 0.8]) == 0.75
    assert roc_auc([0, 0, 1, 1], [0.1, 0.4, 0.35, 0.8]) == pytest.approx(0.75)
    # all scores tied -> 0.5
    assert roc_auc([0, 1, 0, 1], [0.5, 0.5, 0.5, 0.5]) == pytest.approx(0.5)


def test_single_class_is_undefined() -> None:
    assert roc_auc([1, 1], [0.2, 0.9]) is None


def test_length_mismatch_is_an_error() -> None:
    with pytest.raises(ValueError):
        roc_auc([0, 1], [0.5])


def test_precision_recall_f1() -> None:
    result = precision_recall_at(
        [1, 1, 0, 0], [0.9, 0.4, 0.6, 0.1], threshold=0.5
    )
    assert result == {"precision": 0.5, "recall": 0.5, "f1": 0.5}
    assert precision_recall_at([0], [0.1], 0.5)["f1"] == 0.0


def test_multilabel_report_macro_ignores_undefined_labels() -> None:
    report = multilabel_report(
        {"toxic": [0, 1, 0, 1], "threat": [0, 0, 0, 0]},
        {"toxic": [0.1, 0.9, 0.2, 0.8], "threat": [0.1, 0.2, 0.3, 0.4]},
    )
    assert report["macro_roc_auc"] == 1.0
    labels = report["labels"]
    assert isinstance(labels, dict)
    assert labels["threat"]["roc_auc"] is None
    assert labels["toxic"]["support"] == 2.0
