# tests/load/load_report.py
"""Turn what a load test measured into numbers, verdicts and Markdown.

Pure functions, no I/O: `load_test.py` measures, this file judges, and
`test_load_report.py` checks the judging.

All times are seconds since the epoch, from one clock: the load generator and
the containers run on the same host.
"""

import math
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal

ContentType = Literal["text", "image"]

# The SLOs of ARCHITECTURE.md section 1, p95 in milliseconds.
SLO_MS = {"text": 800.0, "image": 1500.0, "push": 1000.0}
# Fewer items than this say little about a 95th percentile.
MIN_ITEMS = 20


@dataclass
class Item:
    """One submitted text or image and what became of it."""

    content_type: ContentType
    # When the item was due, not when a busy client got round to sending it:
    # otherwise a slow system would slow the test down and look fast.
    due_at: float
    accepted_at: float | None = None
    error: str | None = None
    content_id: str | None = None
    decided_at: float | None = None
    decision: str | None = None
    reason: str | None = None
    # When each viewer's WebSocket received the verdict.
    pushed_at: list[float] = field(default_factory=list)


@dataclass(frozen=True)
class Percentiles:
    count: int
    p50: float
    p95: float
    p99: float
    max: float


@dataclass(frozen=True)
class Step:
    """The result of one constant-rate step."""

    rate: float
    duration_s: float
    viewers: int
    submitted: int
    errors: dict[str, int]
    decided: int
    timed_out: int
    accept: Percentiles | None
    text: Percentiles | None
    image: Percentiles | None
    push: Percentiles | None
    pushes_expected: int
    pushes_missing: int
    backlog_at_end: int
    drain_s: float
    failures: list[str]
    warnings: list[str]
    cpu: dict[str, float] = field(default_factory=dict)

    @property
    def passed(self) -> bool:
        return not self.failures


def percentile(values: Sequence[float], q: float) -> float:
    """Nearest-rank percentile (the smallest value covering a share `q`)."""
    if not values:
        raise ValueError("no values")
    ordered = sorted(values)
    return ordered[max(math.ceil(q * len(ordered)) - 1, 0)]


def summarise(seconds: Iterable[float]) -> Percentiles | None:
    """Percentiles in milliseconds, or None without data."""
    ms = [s * 1000 for s in seconds]
    if not ms:
        return None
    return Percentiles(
        count=len(ms),
        p50=round(percentile(ms, 0.50), 1),
        p95=round(percentile(ms, 0.95), 1),
        p99=round(percentile(ms, 0.99), 1),
        max=round(max(ms), 1),
    )


def judge(
    items: Sequence[Item],
    *,
    rate: float,
    duration_s: float,
    viewers: int,
    ended_at: float,
    cpu: dict[str, float] | None = None,
) -> Step:
    """Summarise one step and compare it with the SLOs.

    `ended_at` is when the last item was due. An item that was refused, never
    decided, or decided without all its model results fails the step: a fast
    p95 over the items that survived would hide exactly the overload the test
    looks for.
    """
    errors: dict[str, int] = {}
    for item in items:
        if item.error is not None:
            errors[item.error] = errors.get(item.error, 0) + 1
    accepted = [i for i in items if i.accepted_at is not None]
    decided = [i for i in accepted if i.decided_at is not None]
    timed_out = [i for i in decided if i.reason == "incomplete_results"]

    def latency(kind: ContentType) -> Percentiles | None:
        return summarise(
            i.decided_at - i.due_at
            for i in decided
            if i.content_type == kind and i.decided_at is not None
        )

    text, image = latency("text"), latency("image")
    push = summarise(
        max(at - i.decided_at, 0.0)
        for i in decided
        for at in i.pushed_at
        if i.decided_at is not None
    )
    expected = len(decided) * viewers
    missing = expected - sum(len(i.pushed_at) for i in decided)
    last = max((i.decided_at or 0.0 for i in decided), default=ended_at)

    failures: list[str] = []
    warnings: list[str] = []
    for name, value, slo in (
        ("text", text, SLO_MS["text"]),
        ("image", image, SLO_MS["image"]),
        ("live push", push, SLO_MS["push"]),
    ):
        if value is None:
            warnings.append(f"no {name} samples")
            continue
        if value.p95 > slo:
            failures.append(f"{name} p95 {value.p95:.0f} ms > {slo:.0f} ms")
        if value.count < MIN_ITEMS:
            warnings.append(f"only {value.count} {name} samples")
    if errors:
        failures.append(f"{sum(errors.values())} items were not accepted")
    if len(decided) < len(accepted):
        failures.append(f"{len(accepted) - len(decided)} items got no verdict")
    if timed_out:
        failures.append(
            f"{len(timed_out)} verdicts timed out waiting for a model"
        )
    if missing > 0:
        failures.append(f"{missing} live messages never arrived")

    return Step(
        rate=rate,
        duration_s=duration_s,
        viewers=viewers,
        submitted=len(items),
        errors=errors,
        decided=len(decided),
        timed_out=len(timed_out),
        accept=summarise(
            i.accepted_at - i.due_at
            for i in accepted
            if i.accepted_at is not None
        ),
        text=text,
        image=image,
        push=push,
        pushes_expected=expected,
        pushes_missing=max(missing, 0),
        backlog_at_end=sum(
            1
            for i in accepted
            if i.decided_at is None or i.decided_at > ended_at
        ),
        drain_s=round(max(last - ended_at, 0.0), 1),
        failures=failures,
        warnings=warnings,
        cpu=dict(cpu or {}),
    )


def sustained_rate(steps: Sequence[Step]) -> float | None:
    """The highest rate that passed with every lower rate passing too."""
    best: float | None = None
    for step in sorted(steps, key=lambda s: s.rate):
        if not step.passed:
            break
        best = step.rate
    return best


def _cell(value: Percentiles | None, slo: float | None = None) -> str:
    if value is None:
        return "–"
    mark = "" if slo is None or value.p95 <= slo else " ✗"
    return f"{value.p50:.0f} / {value.p95:.0f} / {value.p99:.0f}{mark}"


def markdown(run: dict[str, Any], steps: Sequence[Step], target: float) -> str:
    """The report. `run` describes the machine and the configuration."""
    best = sustained_rate(steps)
    met = best is not None and best >= target
    lines = [
        f"# Load test {run['id']}",
        "",
        f"**Target: {target:g} events/s within every SLO — "
        f"{'met' if met else 'NOT met'}.** Highest rate that passed: "
        f"{f'{best:g} events/s' if best is not None else 'none'}.",
        "",
        "## Machine and configuration",
        "",
        *(f"- {key}: {value}" for key, value in run["about"].items()),
        "",
        "## Results",
        "",
        "Latencies are p50 / p95 / p99 in milliseconds. Text and image run "
        "from the moment the item was due to its verdict; live push from the "
        "verdict to the viewer.",
        "",
        "| events/s | items | accepted by the API | text (SLO 800) "
        "| image (SLO 1500) | live push (SLO 1000) | backlog at the end "
        "| drained in | result |",
        "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    for step in steps:
        lines.append(
            f"| {step.rate:g} | {step.submitted} | {_cell(step.accept)} "
            f"| {_cell(step.text, SLO_MS['text'])} "
            f"| {_cell(step.image, SLO_MS['image'])} "
            f"| {_cell(step.push, SLO_MS['push'])} "
            f"| {step.backlog_at_end} | {step.drain_s:g} s "
            f"| {'pass' if step.passed else 'FAIL'} |"
        )
    notes = [
        f"- {step.rate:g} events/s: {text}"
        for step in steps
        for text in (*step.failures, *step.warnings)
    ]
    if notes:
        lines += ["", "## What failed or needs care", "", *notes]
    if any(step.cpu for step in steps):
        names = sorted(
            {n for s in steps for n in s.cpu},
            key=lambda n: -max(s.cpu.get(n, 0.0) for s in steps),
        )[:10]
        lines += [
            "",
            "## CPU per container",
            "",
            "Average over the step; 100 % is one core.",
            "",
            "| container | "
            + " | ".join(f"{s.rate:g}/s" for s in steps)
            + " |",
            "| --- | " + " | ".join("---:" for _ in steps) + " |",
        ]
        for name in names:
            cells = " | ".join(f"{s.cpu.get(name, 0.0):.0f} %" for s in steps)
            lines.append(f"| {name} | {cells} |")
    return "\n".join(lines) + "\n"
