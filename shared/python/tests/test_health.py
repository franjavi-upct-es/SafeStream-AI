# shared/python/tests/test_health.py
"""/healthz and /readyz semantics."""

import asyncio

from fastapi import FastAPI
from fastapi.testclient import TestClient

from safestream_common.health import ReadinessCheck, build_health_router


def client(
    checks: dict[str, ReadinessCheck] | None = None, **kw: float
) -> TestClient:
    app = FastAPI()
    app.include_router(build_health_router(checks, **kw))
    return TestClient(app)


async def ok() -> bool:
    return True


async def not_ok() -> bool:
    return False


async def boom() -> bool:
    raise ConnectionError("redpanda unreachable")


async def slow() -> bool:
    await asyncio.sleep(1)
    return True


def test_healthz_ignores_dependencies() -> None:
    response = client({"kafka": boom}).get("/healthz")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_readyz_without_checks_is_ready() -> None:
    response = client().get("/readyz")
    assert response.status_code == 200
    assert response.json() == {"status": "ready", "checks": {}}


def test_readyz_all_checks_pass() -> None:
    response = client({"kafka": ok, "minio": ok}).get("/readyz")
    assert response.status_code == 200
    assert response.json()["checks"] == {"kafka": "ok", "minio": "ok"}


def test_readyz_reports_each_failure_mode() -> None:
    response = client(
        {"kafka": ok, "minio": not_ok, "postgres": boom, "qdrant": slow},
        timeout_s=0.05,
    ).get("/readyz")

    assert response.status_code == 503
    assert response.json() == {
        "status": "not_ready",
        "checks": {
            "kafka": "ok",
            "minio": "failed",
            "postgres": "failed",
            "qdrant": "timeout",
        },
    }


def test_checks_registered_after_startup_are_used() -> None:
    checks: dict[str, ReadinessCheck] = {}
    c = client(checks)
    assert c.get("/readyz").status_code == 200

    checks["kafka"] = not_ok
    assert c.get("/readyz").status_code == 503
