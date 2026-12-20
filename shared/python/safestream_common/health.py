# shared/python/safestream_common/health.py
"""Liveness and readiness endpoints for every service (rule 9).

* `GET /healthz` -- liveness: 200 as long as the process serves requests.
  Never touches dependencies, so a slow broker does not get the container
  restarted.
* `GET /readyz`  -- readiness: runs every registered check concurrently with a
  timeout; 200 only if all pass, 503 otherwise, with a per-check breakdown.

Checks are read from the mapping at request time, so a service can register
them after startup (e.g. once its Kafka producer has connected).
"""

# No `from __future__ import annotations` here: FastAPI resolves route
# annotations at runtime (see decisions-and-learnings from v1 hardening).

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from typing import Literal

from fastapi import APIRouter, Response, status
from pydantic import BaseModel

from safestream_common.logging import get_logger

ReadinessCheck = Callable[[], Awaitable[bool]]
CheckStatus = Literal["ok", "failed", "timeout"]

_log = get_logger(__name__)


class LivenessResponse(BaseModel):
    status: Literal["ok"] = "ok"


class ReadinessResponse(BaseModel):
    status: Literal["ready", "not_ready"]
    checks: dict[str, CheckStatus]


async def _run_check(
    name: str, check: ReadinessCheck, timeout_s: float
) -> CheckStatus:
    try:
        ok = await asyncio.wait_for(check(), timeout=timeout_s)
    except TimeoutError:
        _log.warning(
            "readiness_check_timeout", check=name, timeout_s=timeout_s
        )
        return "timeout"
    except Exception:
        _log.warning("readiness_check_error", check=name, exc_info=True)
        return "failed"
    return "ok" if ok else "failed"


def build_health_router(
    checks: Mapping[str, ReadinessCheck] | None = None,
    *,
    timeout_s: float = 2.0,
) -> APIRouter:
    """Router exposing /healthz and /readyz. Mount it without a prefix."""
    registered: Mapping[str, ReadinessCheck] = (
        checks if checks is not None else {}
    )
    router = APIRouter(tags=["health"])

    @router.get("/healthz", response_model=LivenessResponse)
    async def healthz() -> LivenessResponse:
        return LivenessResponse()

    @router.get(
        "/readyz",
        response_model=ReadinessResponse,
        responses={503: {"model": ReadinessResponse}},
    )
    async def readyz(response: Response) -> ReadinessResponse:
        names = list(registered)
        results = await asyncio.gather(
            *(_run_check(n, registered[n], timeout_s) for n in names)
        )
        statuses: dict[str, CheckStatus] = dict(
            zip(names, results, strict=True)
        )
        ready = all(s == "ok" for s in statuses.values())
        if not ready:
            response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return ReadinessResponse(
            status="ready" if ready else "not_ready", checks=statuses
        )

    return router
