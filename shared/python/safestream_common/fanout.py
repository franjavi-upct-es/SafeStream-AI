# shared/python/safestream_common/fanout.py
"""Live fan-out over Redis pub/sub (ADR-0005, ADR-0017).

Producers (decision-engine for verdicts, api-gateway for reviews) publish
small JSON messages; every api-gateway replica subscribes and pushes them to
its WebSocket clients. Pub/sub is at-most-once: a client that reconnects
reconciles through the REST API. Kafka and PostgreSQL stay authoritative.

Needs the `redis` extra for `RedisBroker`; `InMemoryBroker` (tests) has no
dependency.

Message envelope (internal, versioned by `v`):

    {"type": "decision" | "review", "v": 1, "data": {...},
     "trace": {"traceparent": "..."}}

`trace` is optional: `publish` adds the caller's trace context so the live
push joins the trace of the content it is about, and the gateway removes it
before anything reaches a browser.
"""

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, Literal, Protocol

from opentelemetry import context as otel_context
from opentelemetry import propagate

from safestream_common.config import RedisSettings
from safestream_common.logging import get_logger
from safestream_common.schemas import AuditEvent, Decision

_log = get_logger(__name__)

MESSAGE_VERSION = 1
DECISIONS = "decisions"
REVIEWS = "reviews"
PREVIEW_CHARS = 280
MessageType = Literal["decision", "review"]


class Broker(Protocol):
    async def publish(self, channel: str, message: dict[str, Any]) -> int:
        """Send to every current subscriber; returns how many received it."""
        ...

    def subscribe(
        self, *channels: str
    ) -> contextlib.AbstractAsyncContextManager[
        AsyncIterator[tuple[str, dict[str, Any]]]
    ]: ...

    async def ping(self) -> bool: ...

    async def close(self) -> None: ...


def with_trace(message: dict[str, Any]) -> dict[str, Any]:
    """`message` plus the current trace context, when there is one."""
    carrier: dict[str, str] = {}
    propagate.inject(carrier)
    return {**message, "trace": carrier} if carrier else message


def pop_trace(message: dict[str, Any]) -> otel_context.Context:
    """Remove and decode the trace context `with_trace` added."""
    carrier = message.pop("trace", None)
    return propagate.extract(carrier if isinstance(carrier, dict) else {})


def _iso(value: datetime) -> str:
    return value.isoformat()


def decision_message(
    decision: Decision,
    *,
    content_type: str,
    source: str | None,
    text: str | None,
) -> dict[str, Any]:
    """A verdict for live views: identifiers, verdict, and a text preview."""
    preview = None
    if text is not None:
        preview = (
            text
            if len(text) <= PREVIEW_CHARS
            else text[: PREVIEW_CHARS - 1] + "…"
        )
    return {
        "type": "decision",
        "v": MESSAGE_VERSION,
        "data": {
            "event_id": str(decision.event_id),
            "content_id": str(decision.content_id),
            "idempotency_key": decision.idempotency_key,
            "decision": decision.decision,
            "reason": decision.reason,
            "category": decision.category,
            "score": decision.score,
            "content_type": content_type,
            "source": source,
            "preview": preview,
            "policy_version": decision.policy_version,
            "decided_at": _iso(decision.decided_at),
        },
    }


def review_message(review: AuditEvent) -> dict[str, Any]:
    """A review for live views: who (by role only) did what to which verdict."""
    return {
        "type": "review",
        "v": MESSAGE_VERSION,
        "data": {
            "event_id": str(review.event_id),
            "content_id": str(review.content_id),
            "decision_event_id": str(review.decision_event_id),
            "action": review.action,
            "final_decision": review.final_decision,
            "reviewer_role": review.reviewer.role,
            "occurred_at": _iso(review.occurred_at),
        },
    }


class RedisBroker:
    def __init__(self, client: Any) -> None:
        self._client = client

    @classmethod
    def from_settings(cls, settings: RedisSettings) -> "RedisBroker":
        from redis.asyncio import Redis

        return cls(
            Redis(
                host=settings.host,
                port=settings.port,
                db=settings.db,
                password=settings.password.get_secret_value(),
                ssl=settings.tls,
                socket_timeout=settings.timeout_s,
                socket_connect_timeout=settings.timeout_s,
                health_check_interval=30,
                decode_responses=False,
            )
        )

    @property
    def client(self) -> Any:
        """The underlying client (the gateway's rate limiter shares it)."""
        return self._client

    async def publish(self, channel: str, message: dict[str, Any]) -> int:
        payload = json.dumps(
            with_trace(message), separators=(",", ":")
        ).encode()
        return int(await self._client.publish(channel, payload))

    @asynccontextmanager
    async def subscribe(
        self, *channels: str
    ) -> AsyncIterator[AsyncIterator[tuple[str, dict[str, Any]]]]:
        pubsub = self._client.pubsub(ignore_subscribe_messages=True)
        await pubsub.subscribe(*channels)

        async def messages() -> AsyncIterator[tuple[str, dict[str, Any]]]:
            async for raw in pubsub.listen():
                if raw.get("type") != "message":
                    continue
                channel = raw["channel"]
                channel = (
                    channel.decode() if isinstance(channel, bytes) else channel
                )
                try:
                    yield channel, json.loads(raw["data"])
                except (TypeError, ValueError):
                    _log.warning("fanout_message_undecodable", channel=channel)

        try:
            yield messages()
        finally:
            with contextlib.suppress(Exception):
                await pubsub.unsubscribe()
            with contextlib.suppress(Exception):
                await pubsub.aclose()

    async def ping(self) -> bool:
        try:
            return bool(await self._client.ping())
        except Exception:
            return False

    async def close(self) -> None:
        await self._client.aclose()


class InMemoryBroker:
    """A process-local broker with Redis pub/sub semantics (for tests)."""

    def __init__(self) -> None:
        self._subscribers: dict[str, list[asyncio.Queue[tuple[str, Any]]]] = {}
        self.published: list[tuple[str, dict[str, Any]]] = []
        self.fail = False

    async def publish(self, channel: str, message: dict[str, Any]) -> int:
        if self.fail:
            raise ConnectionError("broker unavailable")
        # Round-trip through JSON, as Redis would.
        decoded = json.loads(json.dumps(with_trace(message)))
        self.published.append((channel, decoded))
        queues = self._subscribers.get(channel, [])
        for queue in queues:
            queue.put_nowait((channel, decoded))
        return len(queues)

    @asynccontextmanager
    async def subscribe(
        self, *channels: str
    ) -> AsyncIterator[AsyncIterator[tuple[str, dict[str, Any]]]]:
        queue: asyncio.Queue[tuple[str, Any]] = asyncio.Queue()
        for channel in channels:
            self._subscribers.setdefault(channel, []).append(queue)

        async def messages() -> AsyncIterator[tuple[str, dict[str, Any]]]:
            while True:
                yield await queue.get()

        try:
            yield messages()
        finally:
            for channel in channels:
                self._subscribers[channel].remove(queue)

    def subscribers(self, channel: str) -> int:
        return len(self._subscribers.get(channel, []))

    async def ping(self) -> bool:
        return not self.fail

    async def close(self) -> None:
        return None
