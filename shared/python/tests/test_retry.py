# shared/python/tests/test_retry.py
"""Backoff policy and the async retry loop."""

import asyncio
import random

import pytest

from safestream_common.retry import RetryError, RetryPolicy, retry_async


class Flaky:
    """Fails `failures` times with `exc`, then returns "ok"."""

    def __init__(self, failures: int, exc: BaseException) -> None:
        self.failures = failures
        self.exc = exc
        self.calls = 0

    async def __call__(self) -> str:
        self.calls += 1
        if self.calls <= self.failures:
            raise self.exc
        return "ok"


class Sleeps:
    def __init__(self) -> None:
        self.waits: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.waits.append(seconds)


async def test_returns_first_success_without_sleeping() -> None:
    sleeps = Sleeps()
    func = Flaky(0, ValueError())
    result = await retry_async("op", func, policy=RetryPolicy(), sleep=sleeps)
    assert result == "ok"
    assert func.calls == 1
    assert sleeps.waits == []


async def test_retries_until_success() -> None:
    sleeps = Sleeps()
    func = Flaky(2, ConnectionError("down"))
    result = await retry_async(
        "op", func, policy=RetryPolicy(attempts=3), sleep=sleeps
    )
    assert result == "ok"
    assert func.calls == 3
    assert len(sleeps.waits) == 2


async def test_raises_retry_error_with_cause_when_exhausted() -> None:
    func = Flaky(5, ConnectionError("down"))
    with pytest.raises(RetryError) as info:
        await retry_async(
            "upload", func, policy=RetryPolicy(attempts=2), sleep=Sleeps()
        )
    assert info.value.attempts == 2
    assert info.value.operation == "upload"
    assert isinstance(info.value.__cause__, ConnectionError)
    assert func.calls == 2


async def test_non_retryable_errors_propagate_immediately() -> None:
    func = Flaky(1, KeyError("bad"))
    with pytest.raises(KeyError):
        await retry_async(
            "op",
            func,
            policy=RetryPolicy(attempts=5),
            retry_on=(ConnectionError,),
            sleep=Sleeps(),
        )
    assert func.calls == 1


async def test_cancellation_is_not_retried() -> None:
    func = Flaky(1, asyncio.CancelledError())
    with pytest.raises(asyncio.CancelledError):
        await retry_async("op", func, policy=RetryPolicy(), sleep=Sleeps())
    assert func.calls == 1


def test_delays_grow_exponentially_and_are_capped() -> None:
    policy = RetryPolicy(attempts=10, base_delay_s=1.0, max_delay_s=4.0)

    class MaxRng(random.Random):
        def uniform(self, a: float, b: float) -> float:
            return b

    rng = MaxRng()
    assert [policy.delay(n, rng) for n in range(1, 6)] == [1, 2, 4, 4, 4]


def test_full_jitter_stays_within_bounds() -> None:
    policy = RetryPolicy(attempts=5, base_delay_s=0.5, max_delay_s=10)
    rng = random.Random(7)
    for n in range(1, 6):
        assert 0 <= policy.delay(n, rng) <= min(10, 0.5 * 2 ** (n - 1))


@pytest.mark.parametrize(
    "kwargs",
    [
        {"attempts": 0},
        {"base_delay_s": -1},
        {"base_delay_s": 2, "max_delay_s": 1},
    ],
)
def test_invalid_policies_are_rejected(kwargs: dict[str, float]) -> None:
    with pytest.raises(ValueError):
        RetryPolicy(**kwargs)  # type: ignore[arg-type]


async def test_give_up_on_wins_over_retry_on() -> None:
    func = Flaky(1, PermissionError("permanent"))
    with pytest.raises(PermissionError):
        await retry_async(
            "op",
            func,
            policy=RetryPolicy(attempts=5),
            retry_on=(Exception,),
            give_up_on=(PermissionError,),
            sleep=Sleeps(),
        )
    assert func.calls == 1
