# services/api-gateway/tests/test_gateway_stream.py
"""WS /ws/stream: authentication, origins, fan-out, limits, slow clients."""

import asyncio
import contextlib
import logging
import time
from collections.abc import Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from api_gateway.auth import Principal
from api_gateway.stream import Hub
from api_gateway.testing import Harness
from safestream_common.fanout import InMemoryBroker
from safestream_common.schemas import utcnow

pytestmark = pytest.mark.filterwarnings(
    "ignore:Payload indexes have no effect:UserWarning"
)


@pytest.fixture(autouse=True)
def _reset_logging() -> Iterator[None]:
    yield
    logging.getLogger().handlers = []


def wait_for_subscription(client: TestClient) -> None:
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        if client.get("/status").json()["stream"]["subscribed"]:
            return
        time.sleep(0.02)
    raise AssertionError("hub never subscribed")


def publish(
    client: TestClient, h: Harness, channel: str, message: dict[str, Any]
) -> None:
    """Publish on the app's event loop (the broker lives there)."""
    portal = client.portal  # type: ignore[attr-defined]
    portal.call(h.broker.publish, channel, message)


def closed_with(client: TestClient, first: Any, **kw: Any) -> int:
    with (
        pytest.raises(WebSocketDisconnect) as info,
        client.websocket_connect("/ws/stream", **kw) as ws,
    ):
        if first is not None:
            ws.send_text(first)
        ws.receive_json()
    return info.value.code


def test_a_reader_receives_decisions_and_reviews() -> None:
    h = Harness()
    key = h.key("ui", {"read"}, "viewer")
    with TestClient(h.app()) as client:
        wait_for_subscription(client)
        with client.websocket_connect(
            "/ws/stream", headers={"origin": "http://ui.test"}
        ) as ws:
            ws.send_json({"type": "auth", "api_key": key})
            assert ws.receive_json() == {
                "type": "ready",
                "client": "ui",
                "role": "viewer",
            }
            publish(
                client,
                h,
                "safestream:decisions",
                {"type": "decision", "v": 1, "data": {"n": 1}},
            )
            publish(
                client,
                h,
                "safestream:reviews",
                {"type": "review", "v": 1, "data": {"n": 2}},
            )
            publish(
                client,
                h,
                "other:channel",
                {"type": "decision", "data": {"n": 3}},
            )
            assert ws.receive_json()["data"] == {"n": 1}
            assert ws.receive_json()["data"] == {"n": 2}
            assert client.get("/status").json()["stream"]["connections"] == 1
        deadline = time.monotonic() + 2
        while (
            client.get("/status").json()["stream"]["connections"]
            and time.monotonic() < deadline
        ):
            time.sleep(0.02)
        assert client.get("/status").json()["stream"]["connections"] == 0


@pytest.mark.parametrize(
    ("first", "code"),
    [
        ("not json", 4400),
        ('{"type": "hello"}', 4400),
        ('{"type": "auth", "api_key": "ssk_wrong"}', 4401),
        ('{"type": "auth"}', 4401),
    ],
)
def test_bad_first_frames_close_the_socket(first: str, code: int) -> None:
    h = Harness()
    with TestClient(h.app()) as client:
        assert closed_with(client, first) == code


def test_keys_without_read_scope_and_foreign_origins_are_refused() -> None:
    h = Harness()
    ingest = h.key("ingest", {"ingest"})
    reader = h.key("ui", {"read"})
    with TestClient(h.app()) as client:
        assert (
            closed_with(client, f'{{"type": "auth", "api_key": "{ingest}"}}')
            == 4403
        )
        assert (
            closed_with(
                client,
                f'{{"type": "auth", "api_key": "{reader}"}}',
                headers={"origin": "https://evil.test"},
            )
            == 4403
        )


def test_the_first_frame_must_come_quickly() -> None:
    h = Harness(ws_auth_timeout_s=0.1)
    with TestClient(h.app()) as client:
        assert closed_with(client, None) == 4400


def test_connections_per_key_are_capped() -> None:
    h = Harness(ws_max_connections_per_client=1)
    key = h.key("ui", {"read"})
    hello = f'{{"type": "auth", "api_key": "{key}"}}'
    with (
        TestClient(h.app()) as client,
        client.websocket_connect("/ws/stream") as ws,
    ):
        ws.send_text(hello)
        assert ws.receive_json()["type"] == "ready"
        assert closed_with(client, hello) == 4429


def test_rate_limited_keys_cannot_connect() -> None:
    h = Harness()
    key = h.key("ui", {"read"}, rate_limit=1)
    with TestClient(h.app()) as client:
        client.get("/v1/me", headers={"X-API-Key": key})
        assert (
            closed_with(client, f'{{"type": "auth", "api_key": "{key}"}}')
            == 4429
        )


def test_idle_connections_get_heartbeats() -> None:
    h = Harness(ws_heartbeat_s=0.05)
    key = h.key("ui", {"read"})
    with (
        TestClient(h.app()) as client,
        client.websocket_connect("/ws/stream") as ws,
    ):
        ws.send_json({"type": "auth", "api_key": key})
        ws.receive_json()
        assert ws.receive_json() == {"type": "ping"}


# -- the hub ---------------------------------------------------------------------------


def principal(name: str = "ui") -> Principal:
    from uuid import uuid4

    return Principal(
        id=uuid4(),
        name=name,
        scopes=frozenset({"read"}),
        role=None,
        rate_limit_per_minute=1,
    )


async def test_a_slow_connection_is_dropped_not_waited_for() -> None:
    hub = Hub(InMemoryBroker(), ["c"], queue_size=2)
    slow = hub.open(principal(), max_per_client=5)
    fast = hub.open(principal("other"), max_per_client=5)
    assert slow is not None and fast is not None
    for n in range(3):
        hub.dispatch({"n": n})
        fast.queue.get_nowait()
    assert slow.overflowed.is_set() and not fast.overflowed.is_set()
    assert hub.stats.dropped_connections == 1
    hub.close(slow)
    hub.close(fast)
    assert hub.connections == 0


async def test_the_hub_resubscribes_after_a_broker_failure() -> None:
    broker = InMemoryBroker()
    failures = [True]
    real = broker.subscribe

    def flaky(*channels: str) -> Any:
        if failures:
            failures.pop()
            raise ConnectionError("redis down")
        return real(*channels)

    broker.subscribe = flaky  # type: ignore[method-assign]
    hub = Hub(broker, ["c"], queue_size=8)
    conn = hub.open(principal(), max_per_client=1)
    assert conn is not None
    stop = asyncio.Event()
    task = asyncio.create_task(hub.run(stop))
    await asyncio.wait_for(hub.subscribed.wait(), timeout=3)
    await broker.publish("c", {"n": 1})
    assert await asyncio.wait_for(conn.queue.get(), 1) == {"n": 1}
    assert hub.stats.subscriber_restarts == 1
    stop.set()
    await broker.publish("c", {"n": 2})
    await asyncio.wait_for(task, 2)


async def test_the_live_push_joins_the_trace_and_hides_it_from_browsers() -> (
    None
):
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
        InMemorySpanExporter,
    )

    from api_gateway.stream import Hub
    from safestream_common.fanout import InMemoryBroker

    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    tracer = provider.get_tracer("t")
    broker = InMemoryBroker()
    with tracer.start_as_current_span("decide") as decided:
        await broker.publish(
            "d", {"type": "decision", "v": 1, "data": {"decided_at": "bad"}}
        )
    [(_, message)] = broker.published
    Hub(broker, ["d"], queue_size=1, tracer=tracer).relay(message)

    assert "trace" not in message
    push = exporter.get_finished_spans()[-1]
    assert push.name == "stream decision push"
    assert push.context.trace_id == decided.get_span_context().trace_id


async def test_the_subscriber_loop_relays_with_trace_and_latency(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The loop itself must use `relay`: with `dispatch`, browsers would get
    the internal `trace` field and the push latency would never be measured."""
    pushes: list[str] = []
    monkeypatch.setattr(
        "api_gateway.stream.metrics.push_latency",
        lambda kind, seconds: pushes.append(kind),
    )
    broker = InMemoryBroker()
    hub = Hub(broker, ["d"], queue_size=5)
    connection = hub.open(principal(), max_per_client=1)
    assert connection is not None
    stop = asyncio.Event()
    task = asyncio.create_task(hub.run(stop))
    await asyncio.wait_for(hub.subscribed.wait(), 2)
    await broker.publish(
        "d",
        {
            "type": "decision",
            "data": {"decided_at": utcnow().isoformat()},
            "trace": {"traceparent": "00-" + "a" * 32 + "-" + "b" * 16 + "-01"},
        },
    )
    received = await asyncio.wait_for(connection.queue.get(), 2)
    stop.set()
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task
    assert "trace" not in received
    assert pushes == ["decision"]
