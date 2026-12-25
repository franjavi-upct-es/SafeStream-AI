# services/api-gateway/api_gateway/ratelimit.py
"""Per-client rate limits in Redis (ADR-0005, ADR-0017).

Fixed one-minute windows: `INCR` on `<prefix>:ratelimit:<client>:<window>`
with an expiry set only on the first hit (`PEXPIRE … NX`), in one MULTI
transaction, so every gateway replica shares one counter. The limit is the
client's `rate_limit_per_minute`. A burst of up to twice the limit is
possible across a window boundary; that is the accepted cost of O(1) Redis
work per request.

If Redis is unreachable the limiter either lets the request through
(`fail_open`, the default: Redis holds no system-of-record data and an outage
should degrade, not stop, moderation) or refuses it.
"""

import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from safestream_common.logging import get_logger

_log = get_logger(__name__)
WINDOW_S = 60


@dataclass(frozen=True, slots=True)
class Verdict:
    allowed: bool
    limit: int
    remaining: int
    reset_s: int
    # The counter could not be read: neither allowed nor refused on merit.
    degraded: bool = False


class RateLimiter:
    def __init__(
        self,
        client: Any,
        *,
        prefix: str,
        fail_open: bool,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._client = client
        self._prefix = prefix
        self._fail_open = fail_open
        self._clock = clock
        self.degraded_count = 0

    async def hit(self, client_id: str, limit: int) -> Verdict:
        window = int(self._clock() // WINDOW_S)
        key = f"{self._prefix}:ratelimit:{client_id}:{window}"
        try:
            async with self._client.pipeline(transaction=True) as pipe:
                pipe.incr(key)
                pipe.pexpire(key, WINDOW_S * 1000, nx=True)
                pipe.pttl(key)
                count, _, ttl_ms = await pipe.execute()
        except Exception:
            self.degraded_count += 1
            _log.warning("rate_limit_unavailable", exc_info=True)
            return Verdict(
                allowed=self._fail_open,
                limit=limit,
                remaining=limit if self._fail_open else 0,
                reset_s=WINDOW_S,
                degraded=True,
            )
        count = int(count)
        reset_s = (
            max(1, -(-int(ttl_ms) // 1000)) if int(ttl_ms) > 0 else WINDOW_S
        )
        return Verdict(
            allowed=count <= limit,
            limit=limit,
            remaining=max(0, limit - count),
            reset_s=reset_s,
        )


def headers(verdict: Verdict) -> dict[str, str]:
    out = {
        "X-RateLimit-Limit": str(verdict.limit),
        "X-RateLimit-Remaining": str(verdict.remaining),
        "X-RateLimit-Reset": str(verdict.reset_s),
    }
    if not verdict.allowed:
        out["Retry-After"] = str(verdict.reset_s)
    return out
