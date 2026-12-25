# tests/integration/test_phase4_api.py
"""Phase 4 exit criteria against a running `core,ml` stack.

    make up && make smoke

Checks:
  * the UI is served with its security headers and proxies /v1 and /ws to
    the gateway on one origin;
  * API keys from api_clients authenticate, scopes are enforced, expired keys
    are refused and per-key rate limits answer 429 with Retry-After;
  * a text ingested through the API reaches WS /ws/stream as a decision,
    within the 1 s push target after `decided_at`;
  * auditors review (confirm, escalate, supervisor resolution, overturn),
    stale reviews conflict, reviews land in audit_reviews and content.audit
    and are pushed to live clients;
  * an overturn reaches the item's Qdrant point (neighbours use reviewed
    verdicts), highlighting explains stored text, an image ingested through
    the API is decided and served back, and the metrics summary counts it.
"""

import asyncio
import io
import json
import time
import uuid
from datetime import datetime
from typing import Any

import pytest
from PIL import Image
from stack import TOPICS, api_key, env, http, query, read_topic, wait_for
from websockets.asyncio.client import connect

from safestream_common.schemas import AuditEvent, parse

pytestmark = pytest.mark.integration


def gateway() -> str:
    return f"http://{env('HOST_BIND_ADDRESS')}:{env('GATEWAY_HTTP_HOST_PORT')}"


def ui() -> str:
    return f"http://{env('HOST_BIND_ADDRESS')}:{env('UI_HTTP_HOST_PORT')}"


def ui_origin() -> str:
    return env("GATEWAY_ALLOWED_ORIGINS").split(",")[0].strip()


@pytest.fixture(scope="module")
def keys() -> dict[str, str]:
    return {
        "read": api_key("it-read", {"read"}, "viewer"),
        "ingest": api_key("it-ingest", {"ingest"}),
        "auditor": api_key("it-auditor", {"read", "audit"}, "auditor"),
        "auditor2": api_key("it-auditor", {"read", "audit"}, "auditor"),
        "supervisor": api_key("it-super", {"read", "audit"}, "supervisor"),
    }


def call(
    method: str, path: str, key: str | None, **kw: Any
) -> tuple[int, Any, dict[str, str]]:
    headers = {"X-API-Key": key} if key else {}
    headers.update(kw.pop("headers", {}))
    return http(method, f"{gateway()}{path}", headers=headers, **kw)


def ingest_text(keys: dict[str, str], text: str) -> dict[str, Any]:
    status, body, _ = call(
        "POST", "/v1/ingest", keys["ingest"], body={"text": text}
    )
    assert status == 202, body
    return body  # type: ignore[no-any-return]


def wait_decision(
    keys: dict[str, str], content_id: str, timeout_s: float = 60
) -> dict[str, Any]:
    def found() -> Any:
        status, body, _ = call(
            "GET", f"/v1/decisions/{content_id}", keys["read"]
        )
        return body if status == 200 else None

    return wait_for(found, timeout_s=timeout_s, every_s=0.5)  # type: ignore[no-any-return]


# -- UI and gateway ---------------------------------------------------------------------


def test_the_ui_is_served_with_security_headers_and_proxies_the_api(
    keys: dict[str, str],
) -> None:
    status, body, headers = http("GET", f"{ui()}/")
    assert status == 200 and b'<div id="root">' in body
    csp = headers["content-security-policy"]
    assert "default-src 'self'" in csp and "frame-ancestors 'none'" in csp
    assert headers["x-content-type-options"] == "nosniff"
    assert http("GET", f"{ui()}/healthz")[0] == 200
    assert http("GET", f"{ui()}/readyz")[0] == 200
    # Deep links fall back to the app.
    assert http("GET", f"{ui()}/triage/anything")[0] == 200
    status, me, _ = http(
        "GET", f"{ui()}/v1/me", headers={"X-API-Key": keys["read"]}
    )
    assert status == 200 and me["role"] == "viewer"


def test_gateway_probes(keys: dict[str, str]) -> None:
    status, body, _ = http("GET", f"{gateway()}/readyz")
    assert status == 200 and set(body["checks"]) == {"database", "kafka"}
    status, body, _ = http("GET", f"{gateway()}/status")
    assert body["dependencies"]["redis"] is True
    assert body["stream"]["subscribed"] is True


# -- auth and rate limits ------------------------------------------------------------------


def test_keys_scopes_and_expiry_are_enforced(keys: dict[str, str]) -> None:
    assert call("GET", "/v1/me", None)[0] == 401
    assert call("GET", "/v1/me", "ssk_not-a-real-key")[0] == 401
    assert call("GET", "/v1/queue", keys["ingest"])[0] == 403
    assert (
        call("POST", "/v1/ingest", keys["read"], body={"text": "x"})[0] == 403
    )
    assert call("POST", "/v1/reviews", keys["read"], body={})[0] == 403
    expired = api_key("it-expired", {"read"}, expires_in_s=-1)
    assert call("GET", "/v1/me", expired)[0] == 401


def test_rate_limits_are_per_key_and_answer_429() -> None:
    tight = api_key("it-tight", {"read"}, rate_limit=3)
    other = api_key("it-other", {"read"}, rate_limit=3)
    results = [call("GET", "/v1/me", tight) for _ in range(4)]
    assert [r[0] for r in results] == [200, 200, 200, 429]
    assert results[0][2]["x-ratelimit-limit"] == "3"
    assert int(results[3][2]["retry-after"]) >= 1
    assert call("GET", "/v1/me", other)[0] == 200


# -- live stream ------------------------------------------------------------------------------


async def _stream_until(
    key: str,
    predicate: Any,
    *,
    through_ui: bool,
    action: Any,
    timeout_s: float = 60,
) -> tuple[dict[str, Any], float]:
    base = ui() if through_ui else gateway()
    uri = base.replace("http://", "ws://") + "/ws/stream"
    async with connect(uri, origin=ui_origin(), open_timeout=10) as ws:  # type: ignore[arg-type]
        await ws.send(json.dumps({"type": "auth", "api_key": key}))
        ready = json.loads(await asyncio.wait_for(ws.recv(), 10))
        assert ready["type"] == "ready"
        await asyncio.to_thread(action)
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            message = json.loads(await asyncio.wait_for(ws.recv(), timeout_s))
            if predicate(message):
                return message, time.time()
    raise AssertionError("no matching message on the stream")


def test_live_decisions_reach_the_ui_within_a_second(
    keys: dict[str, str],
) -> None:
    text = f"live stream probe {uuid.uuid4()}"
    accepted: dict[str, Any] = {}

    def ingest() -> None:
        accepted.update(ingest_text(keys, text))

    message, received_at = asyncio.run(
        _stream_until(
            keys["read"],
            lambda m: (
                m.get("type") == "decision"
                and m["data"]["content_id"] == accepted.get("content_id")
            ),
            through_ui=True,
            action=ingest,
        )
    )
    data = message["data"]
    assert data["preview"] == text and data["source"] == "api"
    decided_at = datetime.fromisoformat(data["decided_at"]).timestamp()
    assert received_at - decided_at <= 1.0, received_at - decided_at


def test_the_stream_refuses_foreign_origins_and_bad_keys(
    keys: dict[str, str],
) -> None:
    from websockets.exceptions import ConnectionClosed, InvalidStatus

    uri = gateway().replace("http://", "ws://") + "/ws/stream"

    async def scenario() -> None:
        with pytest.raises(InvalidStatus):
            async with connect(uri, origin="https://evil.example"):  # type: ignore[arg-type]
                pass
        async with connect(uri, origin=ui_origin()) as ws:  # type: ignore[arg-type]
            await ws.send(json.dumps({"type": "auth", "api_key": "ssk_nope"}))
            with pytest.raises(ConnectionClosed) as info:
                await asyncio.wait_for(ws.recv(), 5)
            assert info.value.rcvd is not None and info.value.rcvd.code == 4401

    asyncio.run(scenario())


# -- reviews -------------------------------------------------------------------------------------


def review(
    key: str,
    decision: dict[str, Any],
    action: str,
    expected: str | None,
    **extra: Any,
) -> tuple[int, Any, dict[str, str]]:
    return call(
        "POST",
        "/v1/reviews",
        key,
        body={
            "decision_event_id": decision["event_id"],
            "action": action,
            "expected_review_id": expected,
            **extra,
        },
    )


def queued_item(keys: dict[str, str]) -> dict[str, Any]:
    def first() -> Any:
        status, page, _ = call(
            "GET",
            "/v1/queue?state=unreviewed&decision=review_required&limit=20",
            keys["read"],
        )
        items = (
            [i for i in page["items"] if i["content"]["type"] == "text"]
            if status == 200
            else []
        )
        return items[0] if items else None

    return wait_for(first, timeout_s=120)  # type: ignore[no-any-return]


def test_auditors_review_and_stale_reviews_conflict(
    keys: dict[str, str],
) -> None:
    item = queued_item(keys)
    status, body, _ = review(
        keys["auditor"], item, "escalate", None, note="unsure"
    )
    assert status == 201, body
    escalation = body["review"]["event_id"]
    assert body["decision"]["review_state"] == "escalated"

    # A second auditor acting on the old view conflicts and sees the new state.
    status, body, _ = review(keys["auditor2"], item, "confirm", None)
    assert status == 409
    assert body["detail"]["decision"]["review_state"] == "escalated"
    # Auditors cannot close an escalation; supervisors can.
    assert (
        review(
            keys["auditor"],
            item,
            "overturn",
            escalation,
            final_decision="allow",
        )[0]
        == 403
    )
    # review_required is not a final verdict: the supervisor resolves it.
    assert review(keys["supervisor"], item, "confirm", escalation)[0] == 422
    status, body, _ = review(
        keys["supervisor"],
        item,
        "overturn",
        escalation,
        final_decision="allow",
    )
    assert status == 201, body
    assert body["review"]["previous_review_id"] == escalation
    assert body["decision"]["effective_decision"] == "allow"

    rows = asyncio.run(
        query(
            "SELECT action, reviewer_role FROM audit_reviews"
            " WHERE decision_event_id = :d ORDER BY created_at",
            d=uuid.UUID(item["event_id"]),
        )
    )
    assert [(r["action"], r["reviewer_role"]) for r in rows] == [
        ("escalate", "auditor"),
        ("overturn", "supervisor"),
    ]
    status, history, _ = call(
        "GET",
        f"/v1/reviews?decision_event_id={item['event_id']}",
        keys["auditor"],
    )
    assert [r["action"] for r in history] == ["escalate", "overturn"]

    def published() -> Any:
        records = asyncio.run(read_topic(TOPICS.audit, 10_000, 10))
        events = [parse(AuditEvent, r.value) for r in records]
        mine = [
            e for e in events if str(e.decision_event_id) == item["event_id"]
        ]
        return mine if len(mine) == 2 else None

    events = wait_for(published, timeout_s=30)
    assert {e.action for e in events} == {"escalate", "overturn"}


def test_an_overturn_is_pushed_live_and_reaches_qdrant(
    keys: dict[str, str],
) -> None:
    item = queued_item(keys)
    seen: dict[str, Any] = {}

    def overturn() -> None:
        status, body, _ = review(
            keys["auditor"], item, "overturn", None, final_decision="block"
        )
        assert status == 201, body
        seen.update(body)

    message, _ = asyncio.run(
        _stream_until(
            keys["read"],
            lambda m: (
                m.get("type") == "review"
                and m["data"]["decision_event_id"] == item["event_id"]
            ),
            through_ui=False,
            action=overturn,
        )
    )
    assert message["data"]["action"] == "overturn"
    assert message["data"]["final_decision"] == "block"
    assert seen["decision"]["effective_decision"] == "block"

    def point() -> Any:
        status, body, _ = http(
            "GET",
            f"http://{env('HOST_BIND_ADDRESS')}:{env('QDRANT_HTTP_HOST_PORT')}"
            f"/collections/moderated_content_embeddings/points/{item['content_id']}",
            headers={"api-key": env("QDRANT_READ_ONLY_API_KEY")},
        )
        payload = body["result"]["payload"] if status == 200 else {}
        return payload if payload.get("reviewed") else None

    payload = wait_for(point, timeout_s=60)
    assert payload["decision"] == "block"
    assert payload["review_action"] == "overturn"
    assert payload["decision_event_id"] == item["event_id"]


# -- highlighting, images and metrics -------------------------------------------------------------


def test_highlighting_explains_the_stored_text(keys: dict[str, str]) -> None:
    accepted = ingest_text(keys, "you are a complete idiot")
    decision = wait_decision(keys, accepted["content_id"])
    status, body, _ = wait_for(
        lambda: (
            (
                r := call(
                    "GET",
                    f"/v1/explanations/{decision['event_id']}",
                    keys["read"],
                )
            )[0]
            == 200
            and r
        ),
        timeout_s=60,
    )
    text = decision["content"]["text"]
    assert [text[s["start"] : s["end"]] for s in body["spans"]] == text.split()
    assert body["model"]["name"]


def test_an_uploaded_image_is_decided_and_served_back(
    keys: dict[str, str],
) -> None:
    buffer = io.BytesIO()
    Image.new("RGB", (32, 32), (120, 30, 200)).save(buffer, format="PNG")
    png = buffer.getvalue()
    boundary = uuid.uuid4().hex
    form = (
        (
            f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="x.png"\r\n'
            "Content-Type: application/octet-stream\r\n\r\n"
        ).encode()
        + png
        + f"\r\n--{boundary}--\r\n".encode()
    )
    status, body, _ = call(
        "POST",
        "/v1/ingest/image",
        keys["ingest"],
        raw=form,
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
    )
    assert status == 202, body
    decision = wait_decision(keys, body["content_id"], timeout_s=90)
    assert decision["content"]["type"] == "image"
    assert [m["worker"] for m in decision["model_versions"]] == ["cv"]
    status, data, headers = call(
        "GET", decision["content"]["media_url"], keys["read"]
    )
    assert status == 200 and data == png
    assert headers["content-type"] == "image/png"


def test_metrics_summary_counts_decisions(keys: dict[str, str]) -> None:
    status, body, _ = call(
        "GET", "/v1/metrics/summary?window_minutes=60", keys["read"]
    )
    assert status == 200
    assert body["decisions"]["total"] > 0
    assert set(body["queue"]) == {"unreviewed", "escalated"}
    assert {m["worker"] for m in body["models"]} >= {"nlp", "embedding"}
    assert body["policies"] and body["latency_ms"]
