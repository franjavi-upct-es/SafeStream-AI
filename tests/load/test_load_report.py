# tests/load/test_load_report.py
"""The load test's arithmetic and verdicts (no stack needed)."""

import pytest
from load_report import Item, Step, judge, markdown, percentile, sustained_rate


def item(
    n: int,
    latency_s: float = 0.3,
    *,
    kind: str = "text",
    push_s: tuple[float, ...] = (0.02, 0.03),
    **changes: object,
) -> Item:
    decided = n + latency_s
    values: dict[str, object] = {
        "content_type": kind,
        "due_at": float(n),
        "accepted_at": n + 0.01,
        "content_id": str(n),
        "decided_at": decided,
        "decision": "allow",
        "reason": "threshold",
        "pushed_at": [decided + p for p in push_s],
        **changes,
    }
    return Item(**values)  # type: ignore[arg-type]


def step(items: list[Item], rate: float = 1.0) -> Step:
    return judge(
        items,
        rate=rate,
        duration_s=len(items) / rate,
        viewers=2,
        ended_at=max(i.due_at for i in items),
    )


GOOD = [item(n) for n in range(30)] + [
    item(n, 0.9, kind="image") for n in range(30, 60)
]


def test_percentiles_use_the_nearest_rank() -> None:
    values = [float(n) for n in range(1, 101)]
    assert percentile(values, 0.50) == 50
    assert percentile(values, 0.95) == 95
    assert percentile([7.0], 0.99) == 7
    with pytest.raises(ValueError, match="no values"):
        percentile([], 0.5)


def test_a_healthy_step_passes() -> None:
    result = step(GOOD)
    assert result.passed and result.warnings == []
    assert result.text is not None and result.text.p95 == pytest.approx(300)
    assert result.image is not None and result.image.p95 == pytest.approx(900)
    assert result.push is not None and result.push.p95 == pytest.approx(30)
    assert result.pushes_expected == 120 and result.pushes_missing == 0


@pytest.mark.parametrize(
    ("bad", "message"),
    [
        (item(99, 0.9), None),  # one slow text in 31 does not move the p95
        (
            item(99, accepted_at=None, decided_at=None, error="HTTP 503"),
            "1 items were not accepted",
        ),
        (item(99, decided_at=None, pushed_at=[]), "1 items got no verdict"),
        (
            item(99, reason="incomplete_results"),
            "1 verdicts timed out waiting for a model",
        ),
        (item(99, push_s=(0.02,)), "1 live messages never arrived"),
    ],
)
def test_items_lost_on_the_way_fail_the_step(
    bad: Item, message: str | None
) -> None:
    result = step([*GOOD, bad])
    assert result.failures == ([message] if message else [])


def test_missing_an_slo_fails_the_step() -> None:
    slow = [item(n, 0.85, push_s=(1.2, 1.2)) for n in range(30)]
    result = step(slow)
    assert result.failures == [
        "text p95 850 ms > 800 ms",
        "live push p95 1200 ms > 1000 ms",
    ]
    assert result.warnings == ["no image samples"]


def test_latency_counts_from_the_due_time_and_the_backlog_is_reported() -> None:
    # Each item is decided later than the one before: the system falls behind.
    result = step([item(n, 0.2 * n) for n in range(30)])
    assert result.text is not None and result.text.max == pytest.approx(5800)
    assert result.backlog_at_end == 5
    assert result.drain_s == pytest.approx(5.8)
    assert not result.passed


def test_the_sustained_rate_stops_at_the_first_failure() -> None:
    slow = [item(n, 2.0) for n in range(30)]
    steps = [step(GOOD, 10), step(slow, 5), step(GOOD, 2)]
    assert sustained_rate(steps) == 2
    assert sustained_rate([step(slow, 1)]) is None


def test_the_report_states_the_outcome_first() -> None:
    run = {"id": "r1", "about": {"CPU": "test"}}
    slow = [item(n, 2.0) for n in range(30)]
    text = markdown(run, [step(GOOD, 2), step(slow, 5)], target=5)
    assert "NOT met" in text.splitlines()[2]
    assert "Highest rate that passed: 2 events/s" in text
    assert "- 5 events/s: text p95 2000 ms > 800 ms" in text
    assert "**Target: 2 events/s within every SLO — met.**" in markdown(
        run, [step(GOOD, 2)], target=2
    )
