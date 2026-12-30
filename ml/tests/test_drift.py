# ml/tests/test_drift.py
import random

import pytest

from safestream_ml.evaluation.drift import (
    compare,
    ks_2samp,
    psi,
    quantile_edges,
)


def normal(n: int, mean: float, seed: int, sd: float = 0.1) -> list[float]:
    rng = random.Random(seed)
    return [rng.gauss(mean, sd) for _ in range(n)]


def test_ks_matches_scipy() -> None:
    stats = pytest.importorskip("scipy.stats")
    cases = [
        (normal(400, 0.5, 1), normal(300, 0.5, 2)),
        (normal(400, 0.5, 1), normal(300, 0.53, 2)),
        (normal(1000, 0.2, 3), normal(200, 0.3, 4)),
        # Ties: scores are often exactly 0 or 1.
        ([0.0] * 50 + [1.0] * 50, [0.0] * 80 + [1.0] * 20),
    ]
    for a, b in cases:
        statistic, p_value = ks_2samp(a, b)
        reference = stats.ks_2samp(a, b, method="exact")
        assert statistic == pytest.approx(reference.statistic, abs=1e-12)
        # Asymptotic against exact: close enough to share a verdict.
        assert p_value == pytest.approx(reference.pvalue, abs=0.03)


def test_psi_grows_with_the_shift() -> None:
    baseline = normal(1000, 0.5, 1)
    same = psi(baseline, normal(1000, 0.5, 2))
    small = psi(baseline, normal(1000, 0.54, 3))
    large = psi(baseline, normal(1000, 0.7, 4))
    assert same < 0.05 < small < 0.5 < large
    assert psi(baseline, baseline) == pytest.approx(0)


def test_concentrated_scores_get_fewer_bins() -> None:
    sample = [0.001] * 95 + [0.2, 0.4, 0.6, 0.8, 0.9]
    assert len(quantile_edges(sample, 10)) < 9
    assert psi(sample, sample) == pytest.approx(0)


def test_constant_baseline_notices_a_change() -> None:
    constant = [0.5] * 300
    assert compare("score:x", constant, [0.5] * 300).status == "stable"
    assert compare("score:x", constant, [0.6] * 300).status == "major"


def test_empty_samples_are_refused() -> None:
    with pytest.raises(ValueError):
        psi([], [1.0])
    with pytest.raises(ValueError):
        ks_2samp([1.0], [])


def test_no_false_alarms_without_drift() -> None:
    """At the default minimum sample, equal distributions stay quiet."""
    alarms = 0
    for seed in range(200):
        rng = random.Random(seed)
        # Beta-shaped scores piled up near 0, like a real toxicity model.
        draw = [rng.betavariate(0.3, 3) for _ in range(1200)]
        alarms += (
            compare("score:x", draw[:1000], draw[1000:]).status != "stable"
        )
    assert alarms <= 2


def test_detects_real_drift() -> None:
    rng = random.Random(7)
    baseline = [rng.betavariate(0.3, 3) for _ in range(1000)]
    shifted = [rng.betavariate(1.2, 3) for _ in range(400)]
    result = compare("score:x", baseline, shifted)
    assert result.status == "major"
    assert result.p_value < 0.01 and not result.is_input
    assert compare("text_length", baseline, shifted).is_input
