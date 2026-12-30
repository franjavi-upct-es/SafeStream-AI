# shared/python/safestream_common/metrics.py
"""Every metric SafeStream services emit (ARCHITECTURE.md section 9, ADR-0020).

Instruments come from the global OpenTelemetry meter: until
`configure_telemetry` installs a provider they are no-ops, so importing this
module costs nothing and unit tests need no setup.

Rules that keep Prometheus healthy and privacy intact:

* names follow `safestream.<area>.<what>`; the Collector turns them into
  `safestream_<area>_<what>_<unit>` for Prometheus;
* attributes have few, known values (topic, worker, verdict, category...).
  Never a content id, a client name or any text.
"""

from __future__ import annotations

from collections.abc import Mapping

from opentelemetry import metrics

_meter = metrics.get_meter("safestream")

# Seconds. Fine around the SLO targets (text 0.8 s, image 1.5 s).
LATENCY_BUCKETS_S = (
    0.005, 0.01, 0.025, 0.05, 0.1, 0.2, 0.4, 0.6, 0.8,
    1.0, 1.5, 2.0, 3.0, 5.0, 10.0, 30.0,
)  # fmt: skip
SCORE_BUCKETS = tuple(round(i / 20, 2) for i in range(1, 21))

# -- Kafka --------------------------------------------------------------------

_published = _meter.create_counter(
    "safestream.kafka.published",
    description="Events published, by topic",
)
_consumed = _meter.create_counter(
    "safestream.kafka.consumed",
    description="Records consumed, by topic and outcome",
)
_dead_lettered = _meter.create_counter(
    "safestream.kafka.dead_lettered",
    description="Records sent to the DLQ, by source topic and error type",
)
_process_duration = _meter.create_histogram(
    "safestream.kafka.process.duration",
    unit="s",
    description="Time to handle one record, retries included",
    explicit_bucket_boundaries_advisory=LATENCY_BUCKETS_S,
)
_lag = _meter.create_gauge(
    "safestream.kafka.consumer.lag",
    description="Records waiting per consumer group, topic and partition",
)


def published(topic: str) -> None:
    _published.add(1, {"topic": topic})


def consumed(topic: str, group: str, outcome: str, seconds: float) -> None:
    attributes = {"topic": topic, "group": group}
    _consumed.add(1, {**attributes, "outcome": outcome})
    _process_duration.record(seconds, attributes)


def dead_lettered(topic: str, error_type: str) -> None:
    _dead_lettered.add(1, {"topic": topic, "error_type": error_type})


def consumer_lag(topic: str, partition: int, group: str, lag: int) -> None:
    _lag.set(lag, {"topic": topic, "partition": partition, "group": group})


# -- inference ----------------------------------------------------------------

_inference_duration = _meter.create_histogram(
    "safestream.inference.duration",
    unit="s",
    description="Model run time per item",
    explicit_bucket_boundaries_advisory=LATENCY_BUCKETS_S,
)
_scores = _meter.create_histogram(
    "safestream.inference.score",
    description="Distribution of model scores per category",
    explicit_bucket_boundaries_advisory=SCORE_BUCKETS,
)


def inference(
    worker: str,
    model: str,
    version: str,
    seconds: float,
    scores: Mapping[str, float] | None,
) -> None:
    _inference_duration.record(
        seconds, {"worker": worker, "model": model, "version": version}
    )
    for category, score in (scores or {}).items():
        _scores.record(
            score,
            {"worker": worker, "category": category, "version": version},
        )


# -- decisions, reviews, live stream ------------------------------------------

_decisions = _meter.create_counter(
    "safestream.decisions",
    description="Verdicts, by verdict, reason and content type",
)
_decision_latency = _meter.create_histogram(
    "safestream.decision.latency",
    unit="s",
    description="From the content event to its verdict",
    explicit_bucket_boundaries_advisory=LATENCY_BUCKETS_S,
)
_fanout = _meter.create_counter(
    "safestream.fanout.messages",
    description="Live messages published on Redis, by channel and outcome",
)
_reviews = _meter.create_counter(
    "safestream.reviews",
    description="Human reviews, by action, reviewer role and machine verdict",
)
_push_latency = _meter.create_histogram(
    "safestream.stream.push.latency",
    unit="s",
    description="From the verdict to its delivery to live clients",
    explicit_bucket_boundaries_advisory=LATENCY_BUCKETS_S,
)
_connections = _meter.create_up_down_counter(
    "safestream.stream.connections",
    description="Open WebSocket connections",
)
_rate_limited = _meter.create_counter(
    "safestream.gateway.rate_limited",
    description="Requests refused by the rate limiter, by reason",
)


def decision(verdict: str, reason: str, content_type: str) -> None:
    _decisions.add(
        1,
        {"decision": verdict, "reason": reason, "content_type": content_type},
    )


def decision_latency(content_type: str, seconds: float) -> None:
    _decision_latency.record(max(seconds, 0.0), {"content_type": content_type})


def fanout(channel: str, *, ok: bool) -> None:
    _fanout.add(1, {"channel": channel, "outcome": "ok" if ok else "failed"})


def review(action: str, role: str, verdict: str) -> None:
    """`verdict` is what the machine had decided."""
    _reviews.add(1, {"action": action, "role": role, "verdict": verdict})


def push_latency(kind: str, seconds: float) -> None:
    _push_latency.record(max(seconds, 0.0), {"type": kind})


def stream_connections(delta: int) -> None:
    _connections.add(delta)


def rate_limited(reason: str) -> None:
    _rate_limited.add(1, {"reason": reason})


# -- HTTP ---------------------------------------------------------------------

_http_duration = _meter.create_histogram(
    "safestream.http.request.duration",
    unit="s",
    description="HTTP requests, by method, route template and status",
    explicit_bucket_boundaries_advisory=LATENCY_BUCKETS_S,
)


def http_request(method: str, route: str, status: int, seconds: float) -> None:
    _http_duration.record(
        seconds, {"method": method, "route": route, "status": status}
    )


# -- model quality (mlops-worker) ---------------------------------------------

_drift_psi = _meter.create_gauge(
    "safestream.drift.psi",
    description="Population stability index against the baseline",
)
_drift_ks = _meter.create_gauge(
    "safestream.drift.ks",
    description="Kolmogorov-Smirnov statistic against the baseline",
)
_retraining = _meter.create_gauge(
    "safestream.model.recommendation",
    description="0 = none, 1 = investigate, 2 = retrain",
)
_confusion = _meter.create_gauge(
    "safestream.evaluation.items",
    description="Labelled items in the evaluation window, by outcome",
)
_quality = _meter.create_gauge(
    "safestream.evaluation.score",
    description="Precision, recall and F1 against ground truth",
)
_purged = _meter.create_counter(
    "safestream.retention.purged",
    description="Rows removed by the retention job, by table",
)


def drift(
    worker: str, version: str, feature: str, *, psi: float, ks: float
) -> None:
    attributes = {"worker": worker, "version": version, "feature": feature}
    _drift_psi.set(psi, attributes)
    _drift_ks.set(ks, attributes)


def recommendation(worker: str, version: str, level: int) -> None:
    _retraining.set(level, {"worker": worker, "version": version})


def evaluation(
    worker: str,
    version: str,
    category: str,
    counts: Mapping[str, int],
    quality: Mapping[str, float | None],
) -> None:
    attributes = {"worker": worker, "version": version, "category": category}
    for outcome, n in counts.items():
        _confusion.set(n, {**attributes, "outcome": outcome})
    for name, value in quality.items():
        if value is not None:
            _quality.set(value, {**attributes, "metric": name})


def purged(table: str, rows: int) -> None:
    _purged.add(rows, {"table": table})
