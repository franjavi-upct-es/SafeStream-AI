# services/api-gateway/api_gateway/stream.py
"""`WS /ws/stream`: live decisions and reviews (ADR-0005, ADR-0017).

One `Hub` per gateway process subscribes to the Redis `decisions` and
`reviews` channels and copies each message into a bounded queue per
connection. A client too slow to keep up is disconnected (close 1013) rather
than slowing everyone down; it reconnects and reconciles through the REST
API (`GET /v1/queue`), since pub/sub is at-most-once anyway.

Protocol (JSON text frames):

    client -> {"type": "auth", "api_key": "..."}      first frame, within
                                                        GATEWAY_WS_AUTH_TIMEOUT_S
    server -> {"type": "ready", "client": "...", "role": ...}
    server -> {"type": "decision" | "review", "v": 1, "data": {...}}
    server -> {"type": "ping"}                          when idle
    client -> {"type": "ping"}                          optional, ignored

Keys travel in the first frame, never in the URL (URLs end up in logs).
Close codes: 4400 bad first frame, 4401 bad key, 4403 missing `read` scope
or origin not allowed, 4429 rate or connection limit, 1013 too slow.
"""

import asyncio
import contextlib
import json
from collections import Counter
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

import anyio
from fastapi import WebSocket, WebSocketDisconnect

from api_gateway.auth import Principal
from safestream_common.fanout import Broker
from safestream_common.logging import get_logger

_log = get_logger(__name__)

CLOSE_BAD_REQUEST = 4400
CLOSE_UNAUTHORISED = 4401
CLOSE_FORBIDDEN = 4403
CLOSE_TOO_MANY = 4429
CLOSE_TOO_SLOW = 1013


@dataclass(eq=False)
class Connection:
    principal: Principal
    queue: asyncio.Queue[dict[str, Any]]
    overflowed: asyncio.Event = field(default_factory=asyncio.Event)


@dataclass
class HubStats:
    delivered: int = 0
    dropped_connections: int = 0
    subscriber_restarts: int = 0

    def as_dict(self) -> dict[str, int]:
        return {
            "delivered": self.delivered,
            "dropped_connections": self.dropped_connections,
            "subscriber_restarts": self.subscriber_restarts,
        }


class Hub:
    def __init__(
        self, broker: Broker, channels: list[str], *, queue_size: int
    ) -> None:
        self._broker = broker
        self._channels = channels
        self._queue_size = queue_size
        self._connections: set[Connection] = set()
        self._per_client: Counter[UUID] = Counter()
        self.subscribed = asyncio.Event()
        self.stats = HubStats()

    @property
    def connections(self) -> int:
        return len(self._connections)

    def open(
        self, principal: Principal, *, max_per_client: int
    ) -> Connection | None:
        if self._per_client[principal.id] >= max_per_client:
            return None
        connection = Connection(principal, asyncio.Queue(self._queue_size))
        self._connections.add(connection)
        self._per_client[principal.id] += 1
        return connection

    def close(self, connection: Connection) -> None:
        if connection in self._connections:
            self._connections.discard(connection)
            self._per_client[connection.principal.id] -= 1
            if self._per_client[connection.principal.id] <= 0:
                del self._per_client[connection.principal.id]

    def dispatch(self, message: dict[str, Any]) -> None:
        for connection in list(self._connections):
            if connection.overflowed.is_set():
                continue
            try:
                connection.queue.put_nowait(message)
                self.stats.delivered += 1
            except asyncio.QueueFull:
                connection.overflowed.set()
                self.stats.dropped_connections += 1

    async def run(self, stop: asyncio.Event) -> None:
        """Subscribe until `stop`; resubscribe with backoff on Redis errors."""
        delay = 0.5
        while not stop.is_set():
            try:
                async with self._broker.subscribe(*self._channels) as messages:
                    self.subscribed.set()
                    delay = 0.5
                    async for _, message in messages:
                        self.dispatch(message)
                        if stop.is_set():
                            break
            except asyncio.CancelledError:
                raise
            except Exception:
                self.stats.subscriber_restarts += 1
                _log.warning("fanout_subscriber_failed", exc_info=True)
            self.subscribed.clear()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=delay)
            delay = min(delay * 2, 10.0)


@dataclass(frozen=True, slots=True)
class StreamPolicy:
    allowed_origins: tuple[str, ...]
    auth_timeout_s: float
    heartbeat_s: float
    max_connections_per_client: int


Authenticate = Callable[[str | None], Awaitable[Principal | None]]
Admit = Callable[[Principal], Awaitable[bool]]


async def serve(
    ws: WebSocket,
    *,
    hub: Hub,
    policy: StreamPolicy,
    authenticate: Authenticate,
    admit: Admit,
) -> None:
    origin = ws.headers.get("origin")
    # Browsers always send Origin; refusing unknown ones stops other sites
    # from opening the stream with a key they phished into the page.
    if origin is not None and origin.rstrip("/") not in policy.allowed_origins:
        await ws.close(code=CLOSE_FORBIDDEN)
        return
    await ws.accept()
    try:
        first = await asyncio.wait_for(
            ws.receive_text(), timeout=policy.auth_timeout_s
        )
        hello = json.loads(first)
        if not isinstance(hello, dict) or hello.get("type") != "auth":
            raise ValueError("first frame must be an auth message")
    except (TimeoutError, ValueError):
        await ws.close(code=CLOSE_BAD_REQUEST)
        return
    except WebSocketDisconnect:
        return
    key = hello.get("api_key")
    principal = await authenticate(key if isinstance(key, str) else None)
    if principal is None:
        await ws.close(code=CLOSE_UNAUTHORISED)
        return
    if not principal.allows("read"):
        await ws.close(code=CLOSE_FORBIDDEN)
        return
    if not await admit(principal):
        await ws.close(code=CLOSE_TOO_MANY)
        return
    connection = hub.open(
        principal, max_per_client=policy.max_connections_per_client
    )
    if connection is None:
        await ws.close(code=CLOSE_TOO_MANY)
        return
    try:
        await ws.send_json(
            {"type": "ready", "client": principal.name, "role": principal.role}
        )
        await _pump(ws, connection, heartbeat_s=policy.heartbeat_s)
    except WebSocketDisconnect:
        pass
    finally:
        hub.close(connection)


async def _pump(
    ws: WebSocket, connection: Connection, *, heartbeat_s: float
) -> None:
    # anyio task group: structured, and it cooperates with the server's own
    # cancellation when a client goes away mid-send.
    async with anyio.create_task_group() as group:

        async def send() -> None:
            try:
                while True:
                    message: dict[str, Any] = {"type": "ping"}
                    with anyio.move_on_after(heartbeat_s):
                        message = await connection.queue.get()
                    await ws.send_json(message)
            except (WebSocketDisconnect, RuntimeError, OSError):
                pass  # the client is gone
            group.cancel_scope.cancel()

        async def receive() -> None:
            try:
                while True:
                    await ws.receive_text()  # pings or noise
            except (WebSocketDisconnect, RuntimeError, OSError):
                pass
            group.cancel_scope.cancel()

        async def watch() -> None:
            await connection.overflowed.wait()
            group.cancel_scope.cancel()

        group.start_soon(send)
        group.start_soon(receive)
        group.start_soon(watch)
    if connection.overflowed.is_set():
        with contextlib.suppress(Exception):
            await ws.close(code=CLOSE_TOO_SLOW)
