# shared/python/safestream_common/testing.py
"""In-memory stand-ins for Kafka and the result repository.

For unit tests of the shared library and of every service; never used at
runtime. They implement the same protocols as the real clients
(`ProducerBackend`, `ConsumerBackend`, `ResultRepository`).
"""

import asyncio
import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from aiokafka import ConsumerRecord, TopicPartition
from aiokafka.errors import CommitFailedError, KafkaConnectionError

from safestream_common.kafka import contract_headers
from safestream_common.schemas import Contract, ModelResult, Worker

TP = TopicPartition("content.raw", 0)


@dataclass
class FakeProducerBackend:
    sent: list[dict[str, Any]] = field(default_factory=list)
    fail_next: int = 0
    started: bool = False

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.started = False

    async def send_and_wait(self, topic: str, **kwargs: Any) -> None:
        if self.fail_next > 0:
            self.fail_next -= 1
            raise KafkaConnectionError("broker unavailable")
        self.sent.append({"topic": topic, **kwargs})

    async def partitions_for(self, topic: str) -> set[int]:
        return {0}

    def on(self, topic: str) -> list[dict[str, Any]]:
        return [m for m in self.sent if m["topic"] == topic]

    def documents(self, topic: str) -> list[dict[str, Any]]:
        return [json.loads(m["value"]) for m in self.on(topic)]


@dataclass
class FakeConsumerBackend:
    """Serves queued batches, then idles; records commits."""

    batches: list[list[ConsumerRecord[bytes, bytes]]] = field(
        default_factory=list
    )
    commits: int = 0
    fail_commit: bool = False
    started: bool = False

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.started = False

    async def getmany(
        self,
        *partitions: TopicPartition,
        timeout_ms: int = 0,
        max_records: int | None = None,
    ) -> Mapping[TopicPartition, list[ConsumerRecord[bytes, bytes]]]:
        if self.batches:
            return {TP: self.batches.pop(0)}
        await asyncio.sleep(0.001)
        return {}

    async def commit(self) -> None:
        if self.fail_commit:
            raise CommitFailedError("rebalanced")
        self.commits += 1


_offset = 0


def record(
    value: bytes | None,
    *,
    headers: list[tuple[str, bytes]] | None = None,
    key: bytes | None = None,
    topic: str = "content.raw",
) -> ConsumerRecord[bytes, bytes]:
    global _offset
    _offset += 1
    return ConsumerRecord(
        topic=topic,
        partition=0,
        offset=_offset,
        timestamp=0,
        timestamp_type=0,
        key=key,
        value=value,
        checksum=None,
        serialized_key_size=len(key or b""),
        serialized_value_size=len(value or b""),
        headers=tuple(headers or ()),
    )


def record_of(event: Contract, **kwargs: Any) -> ConsumerRecord[bytes, bytes]:
    content_id = getattr(event, "content_id", None)
    return record(
        event.to_json_bytes(),
        headers=contract_headers(event),
        key=str(content_id).encode() if content_id else None,
        **kwargs,
    )


class InMemoryResultRepository:
    """Dict-backed `ResultRepository`; `race=True` simulates a lost lookup race."""

    def __init__(self) -> None:
        self.rows: dict[tuple[str, str], ModelResult] = {}
        self.occurred: dict[tuple[str, str], datetime] = {}
        self.race = False
        self.healthy = True

    async def find(
        self, idempotency_key: str, worker: Worker
    ) -> ModelResult | None:
        if self.race:
            return None
        return self.rows.get((idempotency_key, worker))

    async def save(
        self, result: ModelResult, *, source_occurred_at: datetime
    ) -> tuple[ModelResult, bool]:
        key = (result.idempotency_key, result.worker)
        if key in self.rows:
            return self.rows[key], False
        self.rows[key] = result
        self.occurred[key] = source_occurred_at
        return result, True

    async def ping(self) -> bool:
        return self.healthy
