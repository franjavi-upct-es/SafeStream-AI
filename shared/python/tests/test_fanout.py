# shared/python/tests/test_fanout.py
"""Fan-out messages and brokers (the Redis one against fakeredis)."""

import asyncio
from uuid import uuid4

import fakeredis
import pytest
from pydantic import SecretStr, ValidationError

from safestream_common.config import RedisSettings
from safestream_common.fanout import (
    PREVIEW_CHARS,
    InMemoryBroker,
    RedisBroker,
    decision_message,
    review_message,
)
from safestream_common.schemas import (
    AuditEvent,
    ContentEvent,
    Decision,
    Reviewer,
    Thresholds,
    utcnow,
)


def decision() -> Decision:
    event = ContentEvent.new_text("x", source="api")
    return Decision(
        event_id=uuid4(),
        content_id=event.content_id,
        idempotency_key=event.idempotency_key,
        decision="review_required",
        reason="threshold",
        category="toxic",
        score=0.5,
        scores={"toxic": 0.5},
        thresholds=Thresholds(review=0.35, block=0.75),
        policy_version="p-1",
        model_versions=[],
        missing_workers=[],
        decided_at=utcnow(),
    )


def test_redis_settings_need_host_port_and_password() -> None:
    with pytest.raises(ValidationError) as info:
        RedisSettings()  # type: ignore[call-arg]
    assert {e["loc"][0] for e in info.value.errors()} == {
        "host",
        "port",
        "password",
    }
    settings = RedisSettings(host="redis", port=6379, password=SecretStr("pw"))
    assert settings.channel("decisions") == "safestream:decisions"
    with pytest.raises(ValidationError):
        RedisSettings(
            host="redis",
            port=6379,
            password=SecretStr("pw"),
            channel_prefix="A B",
        )


def test_decision_messages_carry_a_bounded_preview() -> None:
    d = decision()
    long = decision_message(
        d, content_type="text", source="api", text="y" * 1000
    )
    assert long["type"] == "decision" and long["v"] == 1
    data = long["data"]
    assert len(data["preview"]) == PREVIEW_CHARS and data["preview"].endswith(
        "…"
    )
    assert data["event_id"] == str(d.event_id)
    assert data["decided_at"] == d.decided_at.isoformat()
    short = decision_message(d, content_type="image", source=None, text=None)
    assert short["data"]["preview"] is None
    assert short["data"]["content_type"] == "image"
    exact = decision_message(
        d, content_type="text", source="api", text="z" * PREVIEW_CHARS
    )
    assert exact["data"]["preview"] == "z" * PREVIEW_CHARS


def test_review_messages_name_the_role_not_the_person() -> None:
    d = decision()
    review = AuditEvent(
        event_id=uuid4(),
        content_id=d.content_id,
        decision_event_id=d.event_id,
        action="overturn",
        final_decision="allow",
        reviewer=Reviewer(id="secret-person-id", role="auditor"),
        occurred_at=utcnow(),
    )
    message = review_message(review)
    assert message["data"]["reviewer_role"] == "auditor"
    assert "secret-person-id" not in str(message)
    assert message["data"]["final_decision"] == "allow"


async def test_in_memory_broker_delivers_to_current_subscribers() -> None:
    broker = InMemoryBroker()
    assert await broker.publish("a", {"n": 0}) == 0
    async with broker.subscribe("a", "b") as messages:
        assert broker.subscribers("a") == 1
        assert await broker.publish("a", {"n": 1}) == 1
        await broker.publish("b", {"n": 2})
        received = [await anext(messages), await anext(messages)]
    assert received == [("a", {"n": 1}), ("b", {"n": 2})]
    assert broker.subscribers("a") == 0
    broker.fail = True
    assert await broker.ping() is False
    with pytest.raises(ConnectionError):
        await broker.publish("a", {})


async def test_redis_broker_publishes_and_subscribes() -> None:
    server = fakeredis.FakeServer()
    publisher = RedisBroker(fakeredis.FakeAsyncRedis(server=server))
    subscriber = RedisBroker(fakeredis.FakeAsyncRedis(server=server))
    assert await publisher.ping() is True
    async with subscriber.subscribe("safestream:decisions") as messages:
        await asyncio.sleep(0.05)
        await publisher.publish(
            "safestream:decisions", {"type": "decision", "x": 1}
        )
        # Garbage on the channel is skipped, not fatal.
        await publisher.client.publish("safestream:decisions", b"not json")
        await publisher.publish(
            "safestream:decisions", {"type": "decision", "x": 2}
        )
        first = await asyncio.wait_for(anext(messages), 2)
        second = await asyncio.wait_for(anext(messages), 2)
    assert first == ("safestream:decisions", {"type": "decision", "x": 1})
    assert second[1]["x"] == 2
    await publisher.close()
    await subscriber.close()


async def test_redis_ping_is_false_when_the_server_is_down() -> None:
    server = fakeredis.FakeServer()
    server.connected = False
    broker = RedisBroker(fakeredis.FakeAsyncRedis(server=server))
    assert await broker.ping() is False
