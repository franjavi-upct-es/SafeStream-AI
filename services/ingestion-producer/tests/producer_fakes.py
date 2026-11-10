# services/ingestion-producer/tests/producer_fakes.py
"""In-memory stand-ins for Kafka and object storage."""

import asyncio
import random
from dataclasses import dataclass, field
from typing import Any

from aiokafka.errors import KafkaConnectionError

from ingestion_producer.media import MediaStoreError
from ingestion_producer.pipeline import Pacer


@dataclass
class FakeKafka:
    """Records sends; can fail the next N sends with a retryable error."""

    sent: list[dict[str, Any]] = field(default_factory=list)
    topics: dict[str, set[int]] = field(default_factory=dict)
    fail_next: int = 0
    events: list[str] = field(default_factory=list)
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
        self.events.append(f"publish:{topic}")

    async def partitions_for(self, topic: str) -> set[int]:
        return self.topics.get(topic, set())

    def on(self, topic: str) -> list[dict[str, Any]]:
        return [m for m in self.sent if m["topic"] == topic]


@dataclass
class FakeMedia:
    bucket: str = "raw-media"
    objects: dict[str, dict[str, Any]] = field(default_factory=dict)
    fail_next: int = 0
    is_ready: bool = True
    events: list[str] | None = None

    async def put(
        self,
        key: str,
        data: bytes,
        *,
        content_type: str,
        metadata: dict[str, str],
    ) -> None:
        if self.fail_next > 0:
            self.fail_next -= 1
            raise MediaStoreError("minio unavailable")
        self.objects[key] = {
            "data": data,
            "content_type": content_type,
            "metadata": metadata,
        }
        if self.events is not None:
            self.events.append(f"upload:{key}")

    async def ready(self) -> bool:
        return self.is_ready


async def no_sleep(_seconds: float) -> None:
    await asyncio.sleep(0)


def instant_pacer() -> Pacer:
    return Pacer(1_000_000.0, sleep=no_sleep)


def seeded() -> random.Random:
    return random.Random(1234)
