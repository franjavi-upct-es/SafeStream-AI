# tests/integration/test_phase3_decisions.py
"""Phase 3 exit criteria against a running `core,ml` stack.

    make up && make smoke

Checks:
  * decision-engine, embedding-worker and api-gateway are ready;
  * every sampled content event gets exactly one stored decision, carrying
    the policy version and the model version of every worker it used;
  * stored decisions are reproducible: recomputing them from the stored model
    results and the policy file gives the same verdict;
  * the registered policy hash equals the hash of shared/config/policies.yaml;
  * every message on content.decisions is a stored decision (rule 4: only
    decision-engine writes it);
  * semantic search returns Qdrant results; an exact duplicate of a
    sanctioned item reports it as a neighbour and is not allowed;
  * the gateway needs an API key, and the read-only Qdrant key cannot write.
"""

import asyncio
import json
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

import pytest
from aiokafka import AIOKafkaProducer
from stack import (
    TOPICS,
    api_key,
    env,
    kafka_login,
    query,
    read_topic,
    wait_for,
)

from decision_engine.engine import matches, reproduce
from decision_engine.policy import SEVERITY, load_policy
from safestream_common.kafka import contract_headers
from safestream_common.schemas import (
    ContentEvent,
    Decision,
    ModelResult,
    Worker,
    parse,
)
from safestream_db.decisions import row_to_decision
from safestream_db.results import row_to_result

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[2]
POLICY = load_policy(ROOT / "shared" / "config" / "policies.yaml")
SAMPLE = 30


def url(port_var: str) -> str:
    return f"http://{env('HOST_BIND_ADDRESS')}:{env(port_var)}"


def http(
    method: str,
    target: str,
    *,
    headers: dict[str, str] | None = None,
    body: Any = None,
) -> tuple[int, Any]:
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(
        target,
        data=data,
        method=method,
        headers={
            **({"Content-Type": "application/json"} if data else {}),
            **(headers or {}),
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            return response.status, json.loads(response.read() or b"null")
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            return exc.code, json.loads(raw or b"null")
        except ValueError:
            return exc.code, raw.decode(errors="replace")


_KEYS: dict[str, str] = {}


def _read_key() -> str:
    if "read" not in _KEYS:
        _KEYS["read"] = api_key("smoke-read", {"read"})
    return _KEYS["read"]


def search(q: str, **params: Any) -> tuple[int, Any]:
    query_string = urllib.parse.urlencode({"q": q, **params})
    return http(
        "GET",
        f"{url('GATEWAY_HTTP_HOST_PORT')}/v1/search?{query_string}",
        headers={"X-API-Key": _read_key()},
    )


async def stored_decisions(keys: list[str]) -> dict[str, Decision]:
    rows = await query(
        "SELECT * FROM decisions WHERE idempotency_key = ANY(:keys)", keys=keys
    )
    return {r["idempotency_key"]: row_to_decision(r) for r in rows}


async def stored_results(key: str) -> dict[Worker, ModelResult]:
    rows = await query(
        "SELECT * FROM model_results WHERE idempotency_key = :key", key=key
    )
    return {r["worker"]: row_to_result(r) for r in rows}


@pytest.fixture(scope="module")
def sample() -> list[ContentEvent]:
    records = asyncio.run(read_topic(TOPICS.raw, SAMPLE, 60))
    events = []
    for record in records:
        try:
            events.append(parse(ContentEvent, record.value))
        except Exception:
            continue  # malformed probes from earlier runs
    assert len(events) >= SAMPLE // 2
    return events


@pytest.fixture(scope="module")
def decided(sample: list[ContentEvent]) -> dict[str, Decision]:
    keys = [e.idempotency_key for e in sample]

    def all_decided() -> dict[str, Decision] | None:
        found = asyncio.run(stored_decisions(keys))
        return found if set(found) == set(keys) else None

    return wait_for(all_decided)  # type: ignore[no-any-return]


# -- services ----------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("port_var", "checks"),
    [
        (
            "DECISION_ENGINE_HTTP_HOST_PORT",
            {"policy", "database", "decisions_topic", "consumer"},
        ),
        (
            "EMBEDDING_WORKER_HTTP_HOST_PORT",
            {
                "model",
                "results_topic",
                "database",
                "vector_store",
                "consumer",
                "consumer_decisions",
            },
        ),
        ("GATEWAY_HTTP_HOST_PORT", {"database", "kafka"}),
    ],
)
def test_phase3_services_are_ready(port_var: str, checks: set[str]) -> None:
    status, body = wait_for(
        lambda: (r := http("GET", f"{url(port_var)}/readyz"))[0] == 200 and r
    )
    assert status == 200
    assert set(body["checks"]) == checks
    assert all(v == "ok" for v in body["checks"].values())


# -- decisions -----------------------------------------------------------------------------


def test_every_sampled_event_is_decided_once_with_versions(
    sample: list[ContentEvent], decided: dict[str, Decision]
) -> None:
    rows = asyncio.run(
        query(
            "SELECT idempotency_key, count(*) AS n FROM decisions"
            " WHERE idempotency_key = ANY(:keys) GROUP BY idempotency_key",
            keys=list(decided),
        )
    )
    assert all(r["n"] == 1 for r in rows)
    for event in sample:
        decision = decided[event.idempotency_key]
        assert decision.content_id == event.content_id
        assert decision.policy_version == POLICY.version
        required = set(POLICY.required_workers[event.content_type])
        used = {m.worker for m in decision.model_versions}
        assert used | set(decision.missing_workers) == required
        assert not used & set(decision.missing_workers)
        if decision.missing_workers:
            assert decision.reason == "incomplete_results"
            assert decision.decision == "review_required"


def test_stored_decisions_are_reproducible(
    decided: dict[str, Decision],
) -> None:
    for key, decision in decided.items():
        results = asyncio.run(stored_results(key))
        for version in decision.model_versions:
            assert results[version.worker].model.version == version.version
        assert matches(decision, reproduce(decision, POLICY, results)), key


def test_policy_changes_are_auditable(decided: dict[str, Decision]) -> None:
    rows = asyncio.run(
        query(
            "SELECT version, content_sha256 FROM policy_versions WHERE version = :v",
            v=POLICY.version,
        )
    )
    assert rows == [
        {"version": POLICY.version, "content_sha256": POLICY.content_sha256()}
    ]
    orphans = asyncio.run(
        query(
            "SELECT count(*) AS n FROM decisions d"
            " LEFT JOIN policy_versions p ON p.version = d.policy_version"
            " WHERE p.version IS NULL"
        )
    )
    assert orphans[0]["n"] == 0


def test_only_decision_engine_publishes_verdicts(
    decided: dict[str, Decision],
) -> None:
    records = asyncio.run(read_topic(TOPICS.decisions, 50, 60))
    assert records, "no messages on content.decisions"
    published = [parse(Decision, r.value) for r in records]
    stored = asyncio.run(
        query(
            "SELECT event_id FROM decisions WHERE event_id = ANY(:ids)",
            ids=[d.event_id for d in published],
        )
    )
    # Republished verdicts reuse the stored event, so every message is a row.
    assert {r["event_id"] for r in stored} == {d.event_id for d in published}
    for record, decision in zip(records, published, strict=True):
        assert record.key == str(decision.content_id).encode()
        headers = {k: v.decode() for k, v in record.headers}
        assert headers["schema"] == "decision"


def test_embedding_results_carry_neighbours_not_scores() -> None:
    records = asyncio.run(read_topic(TOPICS.embedding_results, 10, 60))
    assert records, "no messages on content.embedding.results"
    for record in records:
        result = parse(ModelResult, record.value)
        assert result.worker == "embedding"
        assert result.scores is None and result.neighbours is not None
        assert all(-1 <= n.similarity <= 1 for n in result.neighbours)


# -- semantic search -----------------------------------------------------------------------


def test_search_needs_an_api_key() -> None:
    status, _ = http(
        "GET", f"{url('GATEWAY_HTTP_HOST_PORT')}/v1/search?q=hello"
    )
    assert status == 401


def qdrant_point(content_id: Any) -> dict[str, Any] | None:
    """A point's payload, read with the read-only key."""
    status, body = http(
        "GET",
        f"{url('QDRANT_HTTP_HOST_PORT')}/collections/moderated_content_embeddings"
        f"/points/{content_id}",
        headers={"api-key": env("QDRANT_READ_ONLY_API_KEY")},
    )
    return body["result"]["payload"] if status == 200 else None


def test_semantic_search_finds_indexed_text(
    sample: list[ContentEvent], decided: dict[str, Decision]
) -> None:
    event = next(e for e in sample if e.content_type == "text")
    assert event.payload.text is not None
    wait_for(lambda: qdrant_point(event.content_id), timeout_s=60)

    status, body = search(event.payload.text, limit=50)
    assert status == 200
    results = body["results"]
    similarities = [r["similarity"] for r in results]
    assert similarities == sorted(similarities, reverse=True)
    # The query text itself is indexed. (Tiny test models map many texts to
    # the same vector, so the exact item may tie with others.)
    assert similarities and similarities[0] >= 0.99
    ids = [r["content_id"] for r in results]
    indexed = asyncio.run(
        query(
            "SELECT DISTINCT content_id::text AS id FROM model_results"
            " WHERE worker = 'embedding' AND content_id::text = ANY(:ids)",
            ids=ids,
        )
    )
    assert {r["id"] for r in indexed} == set(ids)
    assert all("text" not in r for r in results)
    assert body["model"]["name"]

    payload = qdrant_point(event.content_id)
    assert payload is not None
    stored = decided[event.idempotency_key]
    # A human overturn (Phase 4) replaces the machine verdict on the point.
    if payload.get("review_action") != "overturn":
        assert payload["decision"] == stored.decision
    assert payload["decision_event_id"] == str(stored.event_id)
    assert payload["policy_version"] == POLICY.version
    assert "text" not in payload


def test_an_exact_duplicate_of_a_sanctioned_item_is_flagged() -> None:
    rows = asyncio.run(
        query(
            "SELECT idempotency_key FROM decisions"
            " WHERE decision <> 'allow' AND category IS NOT NULL"
            " AND reason = 'threshold' ORDER BY decided_at LIMIT 200"
        )
    )
    sanctioned = {r["idempotency_key"] for r in rows}
    events = []
    for record in asyncio.run(read_topic(TOPICS.raw, 2_000, 30)):
        try:
            events.append(parse(ContentEvent, record.value))
        except Exception:
            continue
    candidates = [
        e
        for e in events
        if e.content_type == "text" and e.idempotency_key in sanctioned
    ]
    if not candidates:
        pytest.skip("no sanctioned text item decided by threshold yet")
    original = candidates[0]
    assert original.payload.text is not None
    verdict = asyncio.run(stored_decisions([original.idempotency_key]))[
        original.idempotency_key
    ]
    # Its Qdrant point must carry the verdict before the duplicate is embedded.
    wait_for(
        lambda: (
            (p := qdrant_point(original.content_id)) is not None
            and p["decision"] == verdict.decision
        ),
        timeout_s=60,
    )

    duplicate = ContentEvent.new_text(original.payload.text, source="api")

    async def publish() -> None:
        producer = AIOKafkaProducer(**kafka_login())
        await producer.start()
        try:
            await producer.send_and_wait(
                TOPICS.raw,
                value=duplicate.to_json_bytes(),
                key=str(duplicate.content_id).encode(),
                headers=list(contract_headers(duplicate)),
            )
        finally:
            await producer.stop()

    asyncio.run(publish())
    decision = wait_for(
        lambda: asyncio.run(stored_decisions([duplicate.idempotency_key])).get(
            duplicate.idempotency_key
        ),
        timeout_s=120,
    )
    embedding = asyncio.run(stored_results(duplicate.idempotency_key))[
        "embedding"
    ]
    assert embedding.neighbours, (
        "no sanctioned neighbour for an exact duplicate"
    )
    assert embedding.neighbours[0].similarity >= 0.99
    assert all(n.decision != "allow" for n in embedding.neighbours)
    assert all(
        n.content_id != duplicate.content_id for n in embedding.neighbours
    )
    for n in embedding.neighbours:
        if n.content_id == original.content_id:
            assert (n.decision, n.category) == (
                verdict.decision,
                verdict.category,
            )
    # Identical text scores identically, and a neighbour can only escalate.
    assert decision.missing_workers == []
    assert SEVERITY[decision.decision] >= SEVERITY[verdict.decision]
    assert decision.decision != "allow"


def test_qdrant_read_only_key_can_search_but_not_write() -> None:
    qdrant = url("QDRANT_HTTP_HOST_PORT")
    read_only = {"api-key": env("QDRANT_READ_ONLY_API_KEY")}
    assert http("GET", f"{qdrant}/collections", headers=read_only)[0] == 200
    status, _ = http(
        "PUT",
        f"{qdrant}/collections/it-should-not-exist",
        headers=read_only,
        body={"vectors": {"size": 4, "distance": "Cosine"}},
    )
    assert status in (401, 403)


def test_embed_endpoint_needs_the_internal_token() -> None:
    target = f"{url('EMBEDDING_WORKER_HTTP_HOST_PORT')}/v1/embed"
    assert http("POST", target, body={"texts": ["hi"]})[0] == 401
    status, body = http(
        "POST",
        target,
        body={"texts": ["hi"]},
        headers={"Authorization": f"Bearer {env('EMBEDDING_API_TOKEN')}"},
    )
    assert status == 200 and len(body["vectors"]) == 1
