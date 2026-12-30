# tests/integration/stack.py
"""Helpers shared by the integration tests: environment, Kafka, Postgres."""

import json
import os
import time
import urllib.error
import urllib.request
import uuid
from typing import Any

import pytest
from aiokafka import AIOKafkaConsumer
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from safestream_common.config import TopicSettings
from safestream_db.settings import DatabaseSettings

TOPICS = TopicSettings()
WAIT_S = 180.0


def env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        pytest.skip(f"{name} is not set; run through `make smoke`")
    return value


def kafka() -> str:
    return f"{env('REDPANDA_EXTERNAL_ADVERTISED_HOST')}:{env('REDPANDA_KAFKA_HOST_PORT')}"


def kafka_login() -> dict[str, Any]:
    """aiokafka options for the superuser: tests read and write any topic."""
    return {
        "bootstrap_servers": kafka(),
        "security_protocol": env("KAFKA_SECURITY_PROTOCOL"),
        "sasl_mechanism": env("KAFKA_SASL_MECHANISM"),
        "sasl_plain_username": "safestream-admin",
        "sasl_plain_password": env("KAFKA_ADMIN_PASSWORD"),
    }


def get_json(url: str) -> tuple[int, Any]:
    try:
        with urllib.request.urlopen(url, timeout=10) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read() or b"null")


def database() -> DatabaseSettings:
    return DatabaseSettings(
        host=env("HOST_BIND_ADDRESS"),
        port=int(env("POSTGRES_HOST_PORT")),
        db=env("POSTGRES_DB"),
        user=env("POSTGRES_USER"),
        password=env("POSTGRES_PASSWORD"),  # type: ignore[arg-type]
    )


async def query(sql: str, **params: Any) -> list[dict[str, Any]]:
    engine = create_async_engine(database().url())
    try:
        async with engine.connect() as conn:
            rows = (await conn.execute(text(sql), params)).mappings().all()
            return [dict(r) for r in rows]
    finally:
        await engine.dispose()


async def read_topic(topic: str, want: int, timeout_s: float) -> list[Any]:
    consumer = AIOKafkaConsumer(
        topic,
        **kafka_login(),
        group_id=f"it-{uuid.uuid4()}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    await consumer.start()
    records: list[Any] = []
    try:
        deadline = time.monotonic() + timeout_s
        while len(records) < want and time.monotonic() < deadline:
            batch = await consumer.getmany(timeout_ms=1000)
            for part in batch.values():
                records.extend(part)
    finally:
        await consumer.stop()
    return records


def wait_for(
    predicate: Any, timeout_s: float = WAIT_S, every_s: float = 2.0
) -> Any:
    deadline = time.monotonic() + timeout_s
    last = None
    while time.monotonic() < deadline:
        last = predicate()
        if last:
            return last
        time.sleep(every_s)
    raise AssertionError(
        f"condition not met within {timeout_s}s (last: {last!r})"
    )


def api_key(
    prefix: str,
    scopes: set[str],
    role: str | None = None,
    *,
    rate_limit: int = 10_000,
    expires_in_s: float | None = None,
) -> str:
    """Create an API client straight in PostgreSQL; returns its raw key."""
    import asyncio
    from datetime import timedelta

    from api_gateway.auth import hash_key, new_key
    from safestream_common.schemas import utcnow
    from safestream_db.clients import ApiClientRepository
    from safestream_db.results import create_engine

    key = new_key()

    async def create() -> None:
        engine = create_engine(database())
        try:
            await ApiClientRepository(engine).create(
                name=f"{prefix}-{uuid.uuid4().hex[:8]}",
                key_sha256=hash_key(key),
                scopes=scopes,
                role=role,
                rate_limit_per_minute=rate_limit,
                expires_at=(
                    utcnow() + timedelta(seconds=expires_in_s)
                    if expires_in_s is not None
                    else None
                ),
            )
        finally:
            await engine.dispose()

    asyncio.run(create())
    return key


def http(
    method: str,
    target: str,
    *,
    headers: dict[str, str] | None = None,
    body: Any = None,
    raw: bytes | None = None,
) -> tuple[int, Any, dict[str, str]]:
    """JSON over HTTP; returns (status, decoded body, headers)."""
    data = (
        raw
        if raw is not None
        else (json.dumps(body).encode() if body is not None else None)
    )
    all_headers = dict(headers or {})
    if body is not None:
        all_headers.setdefault("Content-Type", "application/json")
    request = urllib.request.Request(
        target, data=data, method=method, headers=all_headers
    )
    try:
        with urllib.request.urlopen(request, timeout=20) as response:
            payload = response.read()
            hdrs = {k.lower(): v for k, v in response.headers.items()}
            status = response.status
    except urllib.error.HTTPError as exc:
        payload = exc.read()
        hdrs = {k.lower(): v for k, v in exc.headers.items()}
        status = exc.code
    try:
        decoded: Any = json.loads(payload or b"null")
    except ValueError:
        decoded = payload
    return status, decoded, hdrs
