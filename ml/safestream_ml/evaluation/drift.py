# ml/safestream_ml/evaluation/drift.py
"""Has a distribution moved? PSI and Kolmogorov-Smirnov (ADR-0021).

The two tests answer different questions, and drift needs both to agree:

* PSI says how much a distribution moved (effect size). By convention, 0.1
  is worth a look and 0.25 is a major shift.
* The KS p-value says whether that much could be chance. On its own it is a
  poor alarm: with thousands of samples every tiny change is "significant".

Dependency-free, so monitoring does not ship the ML stack.
"""

import math
from bisect import bisect_right
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal

DriftStatus = Literal["stable", "moderate", "major"]
PSI_MODERATE = 0.1
PSI_MAJOR = 0.25
P_VALUE = 0.01


def quantile_edges(sample: Sequence[float], bins: int) -> list[float]:
    """Inner edges that split `sample` into about equal parts.

    Repeated values can make edges coincide; duplacates are dropped, so a
    concentrated distribution (most scores near 0) gets fewer bins.
    """
    ordered = sorted(sample)
    n = len(ordered)
    edges = {ordered[min(n - 1, (i * n) // bins)] for i in range(1, bins)}
    # An edge at the minimum would leave an always-empty first bin.
    return sorted(e for e in edges if e > ordered[0])


def psi(
    baseline: Sequence[float], current: Sequence[float], *, bins: int = 10
) -> float:
    """Population stability index over the baseline's quantile bins."""
    if not baseline or not current:
        raise ValueError("psi needs two non-empty samples")
    edges = quantile_edges(baseline, bins)
    if not edges:
        # A constant baseline: compare "same value" with "anything else".
        value = baseline[0]
        edges = [value, math.nextafter(value, math.inf)]

    def shares(sample: Sequence[float]) -> list[float]:
        counts = [0] * (len(edges) + 1)
        for x in sample:
            counts[bisect_right(edges, x)] += 1
        # Half an item per bin keeps empty bins finite.
        total = len(sample) + 0.5 * len(counts)
        return [(c + 0.5) / total for c in counts]

    return sum(
        (c - b) * math.log(c / b)
        for b, c in zip(shares(baseline), shares(current), strict=True)
    )


def ks_2samp(a: Sequence[float], b: Sequence[float]) -> tuple[float, float]:
    """Two-sided two-sample KS: (statistic, asymptotic p-value)."""
    if not a or not b:
        raise ValueError("ks_2samp needs two non-empty samples")
    x, y = sorted(a), sorted(b)
    n, m = len(x), len(y)
    i = j = 0
    distance = 0.0
    while i < n and j < m:
        value = min(x[i], y[j])
        while i < n and x[i] == value:
            i += 1
        while j < m and y[j] == value:
            j += 1
        distance = max(distance, abs(i / n - j / m))
    return distance, _kolmogorov_sf(distance * math.sqrt(n * m / (n + m)))


def _kolmogorov_sf(t: float) -> float:
    """P(K > t) for the Kolmogorov distribution."""
    if t < 0.2:  # the series converges slowly here, and the answer is 1
        return 1.0
    total = 0.0
    for k in range(1, 101):
        term = 2 * (-1) ** (k - 1) * math.exp(-2 * k * k * t * t)
        total += term
        if abs(term) < 1e-12:
            break
    return min(max(total, 0.0), 1.0)


@dataclass(frozen=True, slots=True)
class FeatureDrift:
    feature: str
    psi: float
    ks: float
    p_value: float
    baseline_size: int
    sample_size: int
    status: DriftStatus

    @property
    def is_input(self) -> bool:
        """An input feature (what users send), not a model output."""
        return not self.feature.startswith("score:")


def compare(
    feature: str, baseline: Sequence[float], current: Sequence[float]
) -> FeatureDrift:
    index = psi(baseline, current)
    statistic, p_value = ks_2samp(baseline, current)
    status: DriftStatus = "stable"
    if p_value < P_VALUE:
        if index >= PSI_MAJOR:
            status = "major"
        elif index >= PSI_MODERATE:
            status = "moderate"
    return FeatureDrift(
        feature=feature,
        psi=round(index, 4),
        ks=round(statistic, 4),
        p_value=p_value,
        baseline_size=len(baseline),
        sample_size=len(current),
        status=status,
    )
