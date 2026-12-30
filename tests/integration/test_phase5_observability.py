# tests/integration/test_phase5_observability.py
"""Phase 5 exit criteria, observability: dashboards are live and traces cross
service boundaries. Needs the `observability` profile and OTEL_ENABLED=true:

    make observability && make smoke
"""

import asyncio
import base64
import json
import time
import urllib.parse
from pathlib import Path
from typing import Any

import pytest
from aiokafka import AIOKafkaProducer
from stack import (
    TOPICS,
    api_key,
    env,
    get_json,
    http,
    kafka_login,
    wait_for,
)

pytestmark = pytest.mark.integration

DASHBOARDS = (
    Path(__file__).resolve().parents[2]
    / "infra/observability/grafana/dashboards"
)
SERVICES = {
    "ingestion-producer",
    "nlp-worker",
    "cv-worker",
    "embedding-worker",
    "decision-engine",
    "api-gateway",
    "mlops-worker",
}


@pytest.fixture(scope="module", autouse=True)
def _exporting() -> None:
    if (
        "observability" not in env("COMPOSE_PROFILES")
        or env("OTEL_ENABLED") != "true"
    ):
        pytest.skip("the observability profile is not enabled")


def grafana(path: str, **params: str) -> Any:
    """Grafana's API, and through its proxy Prometheus, Loki and Tempo."""
    login = f"{env('GRAFANA_ADMIN_USER')}:{env('GRAFANA_ADMIN_PASSWORD')}"
    url = f"http://{env('HOST_BIND_ADDRESS')}:{env('GRAFANA_HOST_PORT')}{path}"
    if params:
        url += "?" + urllib.parse.urlencode(params)
    status, body, _ = http(
        "GET",
        url,
        headers={
            "Authorization": "Basic "
            + base64.b64encode(login.encode()).decode(),
            "Accept": "application/json",
        },
    )
    assert status == 200, (path, params, body)
    return body


def proxy(datasource: str, path: str, **params: str) -> Any:
    return grafana(f"/api/datasources/proxy/uid/{datasource}{path}", **params)


def promql(expression: str) -> list[dict[str, Any]]:
    body = proxy("prometheus", "/api/v1/query", query=expression)
    assert body["status"] == "success", expression
    result: list[dict[str, Any]] = body["data"]["result"]
    return result


def test_every_service_sends_metrics() -> None:
    def reporting() -> bool:
        # Every service serves or consumes something it can count.
        found = {
            s["metric"]["job"]
            for name in (
                "safestream_kafka_published_total",
                "safestream_kafka_consumed_total",
            )
            for s in promql(name)
        }
        return found >= SERVICES

    # The gateway only counts once it has published something.
    key = api_key("it-metrics", {"ingest"})
    http(
        "POST",
        f"http://{env('HOST_BIND_ADDRESS')}:{env('GATEWAY_HTTP_HOST_PORT')}/v1/ingest",
        headers={"X-API-Key": key},
        body={"text": "a comment for the metrics test"},
    )
    assert wait_for(reporting, timeout_s=60)


def test_prometheus_scrapes_everything_and_its_rules_evaluate() -> None:
    down = [s["metric"]["job"] for s in promql("up") if s["value"][1] != "1"]
    assert down == []
    groups = proxy("prometheus", "/api/v1/rules")["data"]["groups"]
    rules = [rule for group in groups for rule in group["rules"]]
    assert len(rules) >= 8
    assert [r["name"] for r in rules if r["health"] != "ok"] == []


def test_the_first_dead_letter_raises_an_alert() -> None:
    async def publish_garbage() -> None:
        producer = AIOKafkaProducer(**kafka_login())
        await producer.start()
        try:
            await producer.send_and_wait(TOPICS.ground_truth, b"not json")
        finally:
            await producer.stop()

    asyncio.run(publish_garbage())
    assert wait_for(
        lambda: promql(
            'ALERTS{alertname="MessagesAreDeadLettered",'
            f'alertstate="firing",topic="{TOPICS.ground_truth}"}}'
        ),
        timeout_s=90,
    )


@pytest.fixture(scope="module")
def content_id() -> str:
    """One text sent through the public API, already decided."""
    host = env("HOST_BIND_ADDRESS")
    base = f"http://{host}:{env('GATEWAY_HTTP_HOST_PORT')}"
    headers = {"X-API-Key": api_key("it-trace", {"ingest", "read"})}
    status, accepted, _ = http(
        "POST",
        f"{base}/v1/ingest",
        headers=headers,
        body={"text": "follow me from the API to the live stream"},
    )
    assert status == 202
    ident: str = accepted["content_id"]
    wait_for(
        lambda: (
            http("GET", f"{base}/v1/decisions/{ident}", headers=headers)[0]
            == 200
        ),
        timeout_s=60,
        every_s=0.5,
    )
    return ident


def spans_of(trace: dict[str, Any]) -> list[tuple[str, str]]:
    """(service, span name) for every span of a Tempo trace."""
    out = []
    for batch in trace.get("batches") or trace["trace"]["resourceSpans"]:
        service = next(
            a["value"]["stringValue"]
            for a in batch["resource"]["attributes"]
            if a["key"] == "service.name"
        )
        for scope in batch["scopeSpans"]:
            out += [(service, span["name"]) for span in scope["spans"]]
    return out


@pytest.fixture(scope="module")
def trace_id(content_id: str) -> str:
    def search() -> str | None:
        found = proxy(
            "tempo",
            "/api/search",
            q=f'{{ span.safestream.content_id = "{content_id}" }}',
        )
        traces = found.get("traces") or []
        assert len(traces) <= 1, "one item, one trace"
        return traces[0]["traceID"].rjust(32, "0") if traces else None

    ident: str = wait_for(search, timeout_s=60)
    return ident


def test_one_trace_follows_an_item_across_every_service(trace_id: str) -> None:
    expected = {
        ("api-gateway", "POST /v1/ingest"),
        ("api-gateway", "content.raw publish"),
        ("nlp-worker", "content.raw process"),
        ("nlp-worker", "infer"),
        ("embedding-worker", "infer"),
        ("decision-engine", "decide"),
        ("decision-engine", "content.decisions publish"),
        ("embedding-worker", "content.decisions process"),
        ("api-gateway", "stream decision push"),
    }

    def missing() -> set[tuple[str, str]]:
        trace = proxy("tempo", f"/api/traces/{trace_id}")
        return expected - set(spans_of(trace))

    deadline = time.monotonic() + 60
    while (left := missing()) and time.monotonic() < deadline:
        time.sleep(2)
    assert left == set()


def test_logs_are_found_by_trace_id(trace_id: str) -> None:
    def services() -> set[str]:
        found = proxy(
            "loki",
            "/loki/api/v1/query_range",
            query=f'{{service_name=~".+"}} |= "{trace_id}"',
            since="15m",
        )
        lines = [
            (stream["stream"]["service_name"], json.loads(line))
            for stream in found["data"]["result"]
            for _, line in stream["values"]
        ]
        assert all(body["trace_id"] == trace_id for _, body in lines)
        return {service for service, _ in lines}

    assert wait_for(
        lambda: "decision-engine" in services(), timeout_s=60, every_s=2
    )


def expressions(dashboard: dict[str, Any]) -> list[tuple[str, str, str]]:
    """(panel title, datasource, expression), variables filled in."""
    values = {
        "$worker": "nlp",
        "$category": "toxic",
        "$__rate_interval": "5m",
    }
    out = []
    for panel in dashboard["panels"]:
        for target in panel.get("targets", ()):
            expression = target["expr"]
            for name, value in values.items():
                expression = expression.replace(name, value)
            out.append(
                (panel["title"], target["datasource"]["uid"], expression)
            )
    return out


# Panels that are rightly empty on a healthy stack nobody is using.
MAY_BE_EMPTY = {
    "Alerts firing",
    "Dead-lettered",
    "Dead-lettered, last hour",
    "API errors and refusals",
    "Reviews by action",
    "Verdict to browser, p95",
    "Overturned by reviewers",
    "Warnings and errors",
}


@pytest.mark.parametrize("name", ["pipeline", "models"])
def test_dashboards_are_live(name: str) -> None:
    source = json.loads((DASHBOARDS / f"{name}.json").read_text())
    served = grafana(f"/api/dashboards/uid/{source['uid']}")
    assert served["meta"]["provisioned"]
    assert len(served["dashboard"]["panels"]) == len(source["panels"])

    empty = set()
    for title, datasource, expression in expressions(source):
        if datasource == "loki":
            proxy(
                "loki",
                "/loki/api/v1/query_range",
                query=expression,
                since="15m",
            )
            continue
        if not promql(expression):
            empty.add(title)
    # Drift needs a full baseline, which a stack started a moment ago lacks.
    if name == "models" and not promql("safestream_drift_psi"):
        empty -= {t for t in empty if "stability" in t or "Kolmogorov" in t}
    assert empty - MAY_BE_EMPTY == set()


def test_telemetry_carries_no_content_and_no_ids() -> None:
    names = proxy("prometheus", "/api/v1/labels", **{"match[]": '{__name__=~"safestream_.+"}'})  # fmt: skip
    assert not {"content_id", "event_id", "client", "text"} & set(names["data"])


def test_probes_are_not_traced() -> None:
    # Every container was probed several times in the last two minutes.
    now = int(time.time())
    found = proxy(
        "tempo",
        "/api/search",
        q='{ name =~ "GET /(readyz|healthz)" }',
        start=str(now - 120),
        end=str(now),
    )
    assert not found.get("traces")


def test_worker_status_is_still_public() -> None:
    url = f"http://{env('HOST_BIND_ADDRESS')}:{env('MLOPS_WORKER_HTTP_HOST_PORT')}"
    assert get_json(f"{url}/readyz")[0] == 200
