# shared/python/safestream_common/retry.py
"""Exponential backoff with full jitter for async operations (rule 6).

Used by producers when the broker or object storage is briefly unavailable,
and by the Phase 2 consumer base before a message is sent to the DLQ.
"""

import asyncio
import random
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from safestream_common.logging import get_logger

_log = get_logger(__name__)


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """`attempts` counts the first try: attempts=3 means up to 2 retries."""

    attempts: int = 3
    base_delay_s: float = 0.2
    max_delay_s: float = 5.0

    def __post_init__(self) -> None:
        if self.attempts < 1:
            raise ValueError("attempts must be >= 1")
        if self.base_delay_s < 0 or self.max_delay_s < self.base_delay_s:
            raise ValueError("need 0 <= base_delay_s <= max_delay_s")

    def delay(self, retry_number: int, rng: random.Random) -> float:
        """Full-jitter delay before retry `retry_number` (1-based)."""
        cap = min(
            self.max_delay_s, self.base_delay_s * 2 ** (retry_number - 1)
        )
        return rng.uniform(0, cap)


class RetryError(Exception):
    """All attempts failed; `__cause__` holds the last exception."""

    def __init__(self, operation: str, attempts: int) -> None:
        self.operation = operation
        self.attempts = attempts
        super().__init__(f"{operation} failed after {attempts} attempt(s)")


async def retry_async[T](
    operation: str,
    func: Callable[[], Awaitable[T]],
    *,
    policy: RetryPolicy,
    retry_on: tuple[type[BaseException], ...] = (Exception,),
    give_up_on: tuple[type[BaseException], ...] = (),
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    rng: random.Random | None = None,
) -> T:
    """Await `func()` until it succeeds or `policy.attempts` is exhausted.

    Exceptions outside `retry_on`, and those matching `give_up_on` (checked
    first), propagate immediately. Cancellation is never retried.
    """
    generator = rng or random.Random()
    for attempt in range(1, policy.attempts + 1):
        try:
            return await func()
        except asyncio.CancelledError:
            raise
        except give_up_on:
            raise
        except retry_on as exc:
            if attempt == policy.attempts:
                raise RetryError(operation, attempt) from exc
            wait = policy.delay(attempt, generator)
            _log.warning(
                "retrying",
                operation=operation,
                attempt=attempt,
                max_attempts=policy.attempts,
                wait_s=round(wait, 3),
                error=f"{type(exc).__name__}: {exc}",
            )
            await sleep(wait)
    raise AssertionError("unreachable")  # pragma: no cover
