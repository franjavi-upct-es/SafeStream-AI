# shared/python/safestream_common/dlq.py
"""List and replay dead letters (docs/runbooks/dlq-replay.md).

    make dlq                                          # what is in content.dlq
    make dlq-show EVENT=<event id>                    # one, with its content
    make dlq-replay ARGS="--error-type retries_exhausted"          # dry run
    make dlq-replay ARGS="--error-type retries_exhausted --yes"

A replay sends the original bytes, key and headers back to the topic they
came from. Nothing new is written, so replaying a verdict to
`content.decisions` does not break rule 4: decision-engine made it. Every
consumer is idempotent (ADR-0014), so replaying twice, or replaying a message
that other consumer groups already handled, changes nothing.

The replayed copy carries a `replayed_from` header with the id of its dead
letter. If it fails again, the new dead letter still has that header, which
is how `list` can tell which entries have already been tried.

An operator tool: it logs in with the credentials in KAFKA_*, which must be
able to read the DLQ and write any topic (the superuser). No service uses it.
"""

import argparse
import asyncio
import base64
import json
import sys
from collections import Counter
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.errors import KafkaError

from safestream_common.config import KafkaSettings, TopicSettings
from safestream_common.kafka import create_kafka_producer, security_options
from safestream_common.schemas import DlqEnvelope, parse

REPLAYED_FROM = "replayed_from"
# The same bytes fail the same way until the code or the contract changes, so
# these are only replayed when asked for by name.
UNREADABLE = frozenset(
    {
        "deserialization",
        "schema_validation",
        "unexpected_schema",
        "unexpected_topic",
    }
)


@dataclass(frozen=True, slots=True)
class Selection:
    event_ids: frozenset[str] = frozenset()
    error_types: frozenset[str] = frozenset()
    services: frozenset[str] = frozenset()
    topics: frozenset[str] = frozenset()


def retried(envelopes: Iterable[DlqEnvelope]) -> set[str]:
    """Ids of dead letters whose replay failed and came back as a new one."""
    return {
        e.original.headers[REPLAYED_FROM]
        for e in envelopes
        if REPLAYED_FROM in e.original.headers
    }


def select(
    envelopes: Sequence[DlqEnvelope], wanted: Selection
) -> list[DlqEnvelope]:
    """The dead letters to replay, oldest first.

    Every filter given must match. Unless named by id, an entry is left out
    when a newer one has replaced it, or when its error type is one that a
    replay cannot fix and that was not asked for.
    """
    replaced = retried(envelopes)
    chosen = []
    for envelope in envelopes:
        event_id = str(envelope.event_id)
        kind = envelope.error.type
        if wanted.event_ids and event_id not in wanted.event_ids:
            continue
        if wanted.error_types and kind not in wanted.error_types:
            continue
        if wanted.services and envelope.service not in wanted.services:
            continue
        if wanted.topics and envelope.source.topic not in wanted.topics:
            continue
        if event_id not in wanted.event_ids:
            if event_id in replaced:
                continue
            if kind in UNREADABLE and kind not in wanted.error_types:
                continue
        chosen.append(envelope)
    return sorted(chosen, key=lambda e: e.failed_at)


def original_record(
    envelope: DlqEnvelope,
) -> tuple[bytes | None, bytes, list[tuple[str, bytes]]]:
    """Key, value and headers as they were, plus `replayed_from`."""
    original = envelope.original
    headers: list[tuple[str, bytes]] = []
    for name, value in original.headers.items():
        if name == REPLAYED_FROM:
            continue
        if name.endswith(".b64"):
            headers.append((name.removesuffix(".b64"), base64.b64decode(value)))
        else:
            headers.append((name, value.encode()))
    headers.append((REPLAYED_FROM, str(envelope.event_id).encode()))
    key = base64.b64decode(original.key_b64) if original.key_b64 else None
    return key, base64.b64decode(original.value_b64), headers


class Sender(Protocol):
    async def send_and_wait(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
        partition: int | None = None,
        timestamp_ms: int | None = None,
        headers: Any = None,
    ) -> Any: ...


async def replay(
    envelopes: Sequence[DlqEnvelope],
    producer: Sender,
    allowed_topics: frozenset[str],
) -> int:
    """Send each original back to its topic; returns how many were sent."""
    unknown = {e.source.topic for e in envelopes} - allowed_topics
    if unknown:
        raise ValueError(f"not a SafeStream topic: {sorted(unknown)}")
    for envelope in envelopes:
        key, value, headers = original_record(envelope)
        await producer.send_and_wait(
            envelope.source.topic, value=value, key=key, headers=headers
        )
    return len(envelopes)


async def read_all(
    settings: KafkaSettings, topic: str
) -> tuple[list[DlqEnvelope], int]:
    """Everything in the DLQ now, and how many entries could not be read."""
    # No group: reading the DLQ must not move anybody's offsets.
    consumer = AIOKafkaConsumer(
        bootstrap_servers=settings.bootstrap_servers,
        client_id=settings.client_id,
        enable_auto_commit=False,
        **security_options(settings),
    )
    await consumer.start()
    envelopes: list[DlqEnvelope] = []
    unreadable = 0
    try:
        await consumer.topics()  # fetches the metadata of every topic
        found = consumer.partitions_for_topic(topic)
        if not found:
            raise LookupError(f"topic {topic!r} does not exist")
        partitions = [TopicPartition(topic, p) for p in sorted(found)]
        consumer.assign(partitions)
        ends = await consumer.end_offsets(partitions)
        starts = await consumer.beginning_offsets(partitions)
        await consumer.seek_to_beginning(*partitions)
        pending = {p for p in partitions if starts[p] < ends[p]}
        while pending:
            batch = await consumer.getmany(*pending, timeout_ms=1000)
            for records in batch.values():
                for record in records:
                    try:
                        envelopes.append(parse(DlqEnvelope, record.value))
                    except ValueError:
                        unreadable += 1
            for partition in list(pending):
                if await consumer.position(partition) >= ends[partition]:
                    pending.discard(partition)
    finally:
        await consumer.stop()
    return sorted(envelopes, key=lambda e: e.failed_at), unreadable


def table(envelopes: Sequence[DlqEnvelope]) -> str:
    """One line per dead letter, without anything a user wrote.

    The error message is left out on purpose: it can quote the content.
    """
    if not envelopes:
        return "The dead-letter queue is empty."
    replaced = retried(envelopes)
    rows = [("failed at", "event id", "service", "from", "error", "replay")]
    for e in envelopes:
        state = "-"
        if str(e.event_id) in replaced:
            state = "failed again"
        elif REPLAYED_FROM in e.original.headers:
            state = "is a retry"
        rows.append(
            (
                e.failed_at.strftime("%Y-%m-%d %H:%M:%S"),
                str(e.event_id),
                e.service,
                f"{e.source.topic}/{e.source.partition}@{e.source.offset}",
                e.error.type,
                state,
            )
        )
    widths = [max(len(row[i]) for row in rows) for i in range(len(rows[0]))]
    lines = [
        "  ".join(c.ljust(w) for c, w in zip(row, widths, strict=True)).rstrip()
        for row in rows
    ]
    counts = Counter(e.error.type for e in envelopes)
    summary = ", ".join(f"{n} {kind}" for kind, n in counts.most_common())
    return "\n".join([*lines, "", f"{len(envelopes)} in total: {summary}"])


def details(envelope: DlqEnvelope) -> str:
    """Everything about one dead letter, its content included."""
    document = envelope.to_document()
    _, value, _ = original_record(envelope)
    document["original"] = {
        "headers": envelope.original.headers,
        "value": value.decode("utf-8", errors="replace"),
    }
    return json.dumps(document, indent=2, ensure_ascii=False)


async def _run(args: argparse.Namespace) -> int:
    settings, topics = KafkaSettings(), TopicSettings()  # type: ignore[call-arg]
    envelopes, unreadable = await read_all(settings, topics.dlq)
    if unreadable:
        print(f"{unreadable} entries are not DLQ envelopes", file=sys.stderr)
    if args.command == "list":
        print(table(envelopes))
        return 0
    if args.command == "show":
        for envelope in envelopes:
            if str(envelope.event_id) == args.event_id:
                print(details(envelope))
                return 0
        print(f"no dead letter {args.event_id}", file=sys.stderr)
        return 1

    chosen = select(
        envelopes,
        Selection(
            frozenset(args.event_id),
            frozenset(args.error_type),
            frozenset(args.service),
            frozenset(args.topic),
        ),
    )
    if not chosen:
        print("Nothing matches.")
        return 0
    print(table(chosen))
    if not args.yes:
        print("\nDry run: add --yes to send them back.")
        return 0
    producer: AIOKafkaProducer = create_kafka_producer(settings)
    await producer.start()
    try:
        allowed = frozenset(topics.model_dump().values()) - {topics.dlq}
        sent = await replay(chosen, producer, allowed)
    finally:
        await producer.stop()
    print(f"\nSent {sent} back.")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m safestream_common.dlq")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("list", help="one line per dead letter, no content")
    show = commands.add_parser(
        "show", help="one dead letter in full (prints the user's content)"
    )
    show.add_argument("event_id")
    again = commands.add_parser(
        "replay", help="send originals back to their topic (dry run by default)"
    )
    for name in ("event-id", "error-type", "service", "topic"):
        again.add_argument(f"--{name}", action="append", default=[])
    again.add_argument("--yes", action="store_true", help="really send them")
    args = parser.parse_args(argv)
    if args.command == "replay" and not (
        args.event_id or args.error_type or args.service or args.topic
    ):
        parser.error("say what to replay: --event-id, --error-type, ...")
    try:
        return asyncio.run(_run(args))
    except (KafkaError, LookupError, ValueError) as exc:
        print(f"error: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
