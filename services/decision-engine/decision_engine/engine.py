# services/decision-engine/decision_engine/engine.py
"""Join model results per content revision and publish one verdict (ADR-0015).

Inputs (one consumer, four topics): `content.raw` and the three
`content.*.results` topics. State lives in PostgreSQL, not in memory:

* each content revision is tracked in `pending_decisions` with a deadline
  (`track` is idempotent, and a result may arrive before its content event:
  the worker implies the content type);
* results are read from `model_results`, which the workers write before they
  publish, so the database is the single source of truth;
* once every required worker has a result the policy decides; otherwise the
  sweeper decides at the deadline with `incomplete_results`;
* `decisions` is unique per idempotency key, so concurrent replicas and
  redeliveries store exactly one verdict; the stored one is (re)published.

A crash between storing and publishing leaves the pending row behind; the
sweeper then finds the stored decision and publishes it.

Phase 4 (ADR-0018): content events are also stored in `content_events`, so
auditors can read what was judged, and every new verdict is announced on the
Redis `decisions` channel for live views. That announcement is best effort:
a Redis outage is logged and counted, never retried, and never blocks a
decision (ADR-0005).

Phase 5 (ADR-0022): the copy stored in `content_events`, and therefore the
live preview taken from it, has personal data masked by a `Redactor`.
"""

import asyncio
import contextlib
from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Protocol
from uuid import UUID, uuid4

from opentelemetry import trace
from opentelemetry.trace import Tracer

from decision_engine.policy import Outcome, Policy, content_type_of, decide
from safestream_common import metrics
from safestream_common.config import TopicSettings
from safestream_common.consumer import Record
from safestream_common.fanout import Broker, decision_message
from safestream_common.kafka import ContractProducer
from safestream_common.logging import get_logger
from safestream_common.redaction import Redactor
from safestream_common.schemas import (
    ContentEvent,
    ContentType,
    Decision,
    ModelResult,
    ModelVersion,
    SemanticMatch,
    Thresholds,
    Worker,
    utcnow,
)
from safestream_db.content import StoredContent
from safestream_db.decisions import PendingItem

_log = get_logger(__name__)


class DecisionStore(Protocol):
    async def find(self, idempotency_key: str) -> Decision | None: ...

    async def save(self, decision: Decision) -> tuple[Decision, bool]: ...


class ContentStore(Protocol):
    async def save(self, event: ContentEvent) -> bool: ...

    async def get(self, idempotency_key: str) -> StoredContent | None: ...


class PendingStore(Protocol):
    async def track(
        self,
        idempotency_key: str,
        content_id: UUID,
        content_type: ContentType,
        timeout: timedelta,
    ) -> PendingItem: ...

    async def remove(self, idempotency_key: str) -> None: ...

    async def claim_expired(
        self, *, limit: int, lease: timedelta
    ) -> list[PendingItem]: ...


class ResultLookup(Protocol):
    async def find_all(
        self, idempotency_key: str
    ) -> dict[Worker, ModelResult]: ...


@dataclass
class EngineStats:
    decided: Counter[str] = field(default_factory=Counter)
    reasons: Counter[str] = field(default_factory=Counter)
    duplicates: int = 0
    late_results: int = 0
    republished: int = 0
    sweeps: int = 0
    sweep_errors: int = 0
    content_stored: int = 0
    fanout_published: int = 0
    fanout_failed: int = 0
    redactions: Counter[str] = field(default_factory=Counter)

    def as_dict(self) -> dict[str, Any]:
        return {
            "content_stored": self.content_stored,
            "redactions": dict(self.redactions),
            "fanout_published": self.fanout_published,
            "fanout_failed": self.fanout_failed,
            "decided": dict(self.decided),
            "reasons": dict(self.reasons),
            "duplicates": self.duplicates,
            "late_results": self.late_results,
            "republished": self.republished,
            "sweeps": self.sweeps,
            "sweep_errors": self.sweep_errors,
        }


def build_decision(
    outcome: Outcome,
    *,
    policy: Policy,
    idempotency_key: str,
    content_id: UUID,
    results: Mapping[Worker, ModelResult],
    decided_at: datetime,
) -> Decision:
    match = outcome.semantic_match
    return Decision(
        event_id=uuid4(),
        content_id=content_id,
        idempotency_key=idempotency_key,
        decision=outcome.decision,
        reason=outcome.reason,
        category=outcome.category,
        score=outcome.score,
        scores=outcome.scores,
        semantic_match=(
            SemanticMatch(
                content_id=match.content_id,
                similarity=match.similarity,
                category=match.category,
            )
            if match is not None
            else None
        ),
        thresholds=Thresholds(
            review=outcome.thresholds.review, block=outcome.thresholds.block
        ),
        policy_version=policy.version,
        model_versions=[
            ModelVersion(
                worker=w,
                name=results[w].model.name,
                version=results[w].model.version,
            )
            for w in sorted(results)
        ],
        missing_workers=outcome.missing_workers,
        decided_at=decided_at,
    )


def decided_content_type(decision: Decision) -> ContentType:
    """The content type a verdict was for, from the workers it involved."""
    workers = {m.worker for m in decision.model_versions}
    workers |= set(decision.missing_workers)
    return "image" if "cv" in workers else "text"


def reproduce(
    stored: Decision, policy: Policy, results: Mapping[Worker, ModelResult]
) -> Outcome:
    """Recompute a stored verdict from its recorded inputs.

    Only results of workers that were present at decision time count, so a
    late result never changes the replay.
    """
    missing = set(stored.missing_workers)
    used = {w: r for w, r in results.items() if w not in missing}
    used = {
        w: used[w]
        for w in (m.worker for m in stored.model_versions)
        if w in used
    }
    return decide(policy, used, missing)


def matches(stored: Decision, outcome: Outcome) -> bool:
    """Whether a stored decision equals a recomputed outcome."""
    match = stored.semantic_match
    recomputed = outcome.semantic_match
    return (
        stored.decision == outcome.decision
        and stored.reason == outcome.reason
        and stored.category == outcome.category
        and stored.score == outcome.score
        and stored.scores == outcome.scores
        and (stored.thresholds.review, stored.thresholds.block)
        == (outcome.thresholds.review, outcome.thresholds.block)
        and list(stored.missing_workers) == list(outcome.missing_workers)
        and (match is None) == (recomputed is None)
        and (
            match is None
            or recomputed is None
            or (match.content_id, match.similarity, match.category)
            == (
                recomputed.content_id,
                recomputed.similarity,
                recomputed.category,
            )
        )
    )


class DecisionEngine:
    def __init__(
        self,
        *,
        policy: Policy,
        decisions: DecisionStore,
        pending: PendingStore,
        results: ResultLookup,
        producer: ContractProducer,
        topics: TopicSettings,
        content: ContentStore,
        redactor: Redactor | None = None,
        broker: Broker | None = None,
        decisions_channel: str = "safestream:decisions",
        tracer: Tracer | None = None,
        clock: Callable[[], datetime] = utcnow,
        lease: timedelta = timedelta(seconds=30),
        sweep_batch: int = 100,
        sweep_interval_s: float = 1.0,
    ) -> None:
        self.policy = policy
        self._decisions = decisions
        self._pending = pending
        self._results = results
        self._producer = producer
        self._topic = topics.decisions
        self._content = content
        self._redactor = redactor
        self._broker = broker
        self._channel = decisions_channel
        self._tracer = tracer or trace.get_tracer(__name__)
        self._clock = clock
        self._timeout = timedelta(milliseconds=policy.result_timeout_ms)
        self._lease = lease
        self._sweep_batch = sweep_batch
        self._sweep_interval_s = sweep_interval_s
        self.stats = EngineStats()

    # -- consuming -----------------------------------------------------------------

    async def handle(
        self, event: ContentEvent | ModelResult, record: Record
    ) -> None:
        if isinstance(event, ContentEvent):
            content_type: ContentType = event.content_type
            if await self._content.save(self._redacted(event)):
                self.stats.content_stored += 1
        else:
            content_type = content_type_of(event.worker)
        key = event.idempotency_key

        existing = await self._decisions.find(key)
        if existing is not None:
            if isinstance(event, ContentEvent):
                # Redelivered content: publish the stored verdict again.
                self.stats.duplicates += 1
                await self._producer.publish(self._topic, existing)
            else:
                self.stats.late_results += 1
                _log.info(
                    "late_result_ignored",
                    idempotency_key=key,
                    worker=event.worker,
                    decision=existing.decision,
                )
            return

        await self._pending.track(
            key, event.content_id, content_type, self._timeout
        )
        await self.try_decide(key, event.content_id, content_type, force=False)

    def _redacted(self, event: ContentEvent) -> ContentEvent:
        """The event as it is stored for auditors, without personal data.

        Only the stored copy changes: the models score the original text.
        """
        text = event.payload.text
        if self._redactor is None or text is None:
            return event
        clean, found = self._redactor.redact(text)
        if not found:
            return event
        self.stats.redactions.update(found)
        return event.model_copy(
            update={"payload": event.payload.model_copy(update={"text": clean})}
        )

    # -- deciding --------------------------------------------------------------------

    async def try_decide(
        self,
        key: str,
        content_id: UUID,
        content_type: ContentType,
        *,
        force: bool,
    ) -> Decision | None:
        required = set(self.policy.required_workers[content_type])
        available = await self._results.find_all(key)
        present = {w: r for w, r in available.items() if w in required}
        missing = required - set(present)
        if missing and not force:
            return None

        with self._tracer.start_as_current_span(
            "decide",
            attributes={
                "safestream.content_id": str(content_id),
                "safestream.policy_version": self.policy.version,
                "safestream.missing_workers": ",".join(sorted(missing)),
            },
        ) as span:
            outcome = decide(self.policy, present, missing)
            decision = build_decision(
                outcome,
                policy=self.policy,
                idempotency_key=key,
                content_id=content_id,
                results=present,
                decided_at=self._clock(),
            )
            stored, created = await self._decisions.save(decision)
            span.set_attribute("safestream.decision", stored.decision)
            if created:
                self.stats.decided[stored.decision] += 1
                self.stats.reasons[stored.reason] += 1
                metrics.decision(stored.decision, stored.reason, content_type)
            await self._producer.publish(self._topic, stored)
            await self._pending.remove(key)
        if created:
            await self.announce(stored, created=True)
        _log.info(
            "decided",
            content_id=str(content_id),
            decision=stored.decision,
            reason=stored.reason,
            category=stored.category,
            score=stored.score,
            missing_workers=list(stored.missing_workers),
            policy_version=stored.policy_version,
            created=created,
        )
        return stored

    async def announce(
        self, decision: Decision, *, created: bool = False
    ) -> None:
        """Best-effort live fan-out of a verdict (never raises)."""
        if self._broker is None:
            return
        try:
            content = await self._content.get(decision.idempotency_key)
            if created and content is not None:
                metrics.decision_latency(
                    content.content_type,
                    (decision.decided_at - content.occurred_at).total_seconds(),
                )
            message = decision_message(
                decision,
                content_type=(
                    content.content_type
                    if content is not None
                    else decided_content_type(decision)
                ),
                source=content.source if content is not None else None,
                text=content.text if content is not None else None,
            )
            await self._broker.publish(self._channel, message)
            self.stats.fanout_published += 1
            metrics.fanout("decisions", ok=True)
        except Exception:
            self.stats.fanout_failed += 1
            metrics.fanout("decisions", ok=False)
            _log.warning(
                "decision_fanout_failed",
                content_id=str(decision.content_id),
                exc_info=True,
            )

    # -- timeouts ---------------------------------------------------------------------

    async def sweep_once(self) -> int:
        """Decide every expired pending item; returns how many were handled."""
        items = await self._pending.claim_expired(
            limit=self._sweep_batch, lease=self._lease
        )
        for item in items:
            existing = await self._decisions.find(item.idempotency_key)
            if existing is not None:
                # Stored but maybe never published (crash in between).
                self.stats.republished += 1
                await self._producer.publish(self._topic, existing)
                await self._pending.remove(item.idempotency_key)
                await self.announce(existing)
                continue
            await self.try_decide(
                item.idempotency_key,
                item.content_id,
                item.content_type,
                force=True,
            )
        return len(items)

    async def run_sweeper(self, stop: asyncio.Event) -> None:
        _log.info("sweeper_started", interval_s=self._sweep_interval_s)
        while not stop.is_set():
            try:
                handled = await self.sweep_once()
                self.stats.sweeps += 1
            except Exception:
                # Transient (database, broker): leases expire, the next sweep retries.
                self.stats.sweep_errors += 1
                _log.warning("sweep_failed", exc_info=True)
                handled = 0
            if handled < self._sweep_batch:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(
                        stop.wait(), timeout=self._sweep_interval_s
                    )
