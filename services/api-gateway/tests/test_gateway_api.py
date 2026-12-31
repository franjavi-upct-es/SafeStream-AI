# services/api-gateway/tests/test_gateway_api.py
"""The REST API end to end against in-memory services."""

import asyncio
import logging
import math
from collections.abc import Iterator
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient

from api_gateway.testing import Harness
from safestream_common.schemas import (
    AuditEvent,
    ContentEvent,
    Decision,
    Thresholds,
    parse,
    utcnow,
)

pytestmark = pytest.mark.filterwarnings(
    "ignore:Payload indexes have no effect:UserWarning"
)
PNG = b"\x89PNG\r\n\x1a\n" + b"\x00" * 64


@pytest.fixture(autouse=True)
def _reset_logging() -> Iterator[None]:
    yield
    logging.getLogger().handlers = []


def make_decision(
    decision: str = "review_required",
    *,
    category: str | None = "toxic",
    minutes_ago: int = 0,
    cv: bool = False,
) -> Decision:
    event = ContentEvent.new_text("x", source="api")
    return Decision(
        event_id=uuid4(),
        content_id=event.content_id,
        idempotency_key=event.idempotency_key,
        decision=decision,  # type: ignore[arg-type]
        reason="threshold",
        category=category,
        score=0.5 if category else None,
        scores={category: 0.5} if category else {},
        thresholds=Thresholds(review=0.35, block=0.75),
        policy_version="p-1",
        model_versions=[  # type: ignore[list-item]
            {"worker": "cv" if cv else "nlp", "name": "m", "version": "rev1"}
        ],
        missing_workers=[],
        decided_at=utcnow() - timedelta(minutes=minutes_ago),
    )


class Api:
    def __init__(self, h: Harness, client: TestClient) -> None:
        self.h = h
        self.client = client

    def get(self, path: str, key: str, **kw: Any) -> Any:
        return self.client.get(path, headers={"X-API-Key": key}, **kw)

    def post(self, path: str, key: str, **kw: Any) -> Any:
        return self.client.post(path, headers={"X-API-Key": key}, **kw)


@pytest.fixture
def h() -> Harness:
    return Harness()


@pytest.fixture
def api(h: Harness) -> Iterator[Api]:
    with TestClient(h.app()) as client:
        yield Api(h, client)


@pytest.fixture
def keys(h: Harness) -> dict[str, str]:
    return {
        "reader": h.key("reader", {"read"}),
        "ingest": h.key("ingest", {"ingest"}),
        "auditor": h.key("auditor", {"read", "audit"}, "auditor"),
        "auditor2": h.key("auditor-2", {"read", "audit"}, "auditor"),
        "supervisor": h.key("supervisor", {"read", "audit"}, "supervisor"),
        "admin": h.key("admin", {"admin"}, "admin"),
        "viewer": h.key("viewer", {"read"}, "viewer"),
    }


# -- auth, limits, probes ----------------------------------------------------------------


def test_probes_and_identity(api: Api, keys: dict[str, str]) -> None:
    assert api.client.get("/healthz").status_code == 200
    ready = api.client.get("/readyz")
    assert ready.status_code == 200, ready.json()
    assert set(ready.json()["checks"]) == {"database", "kafka"}
    me = api.get("/v1/me", keys["auditor"])
    assert me.status_code == 200
    assert me.json()["name"] == "auditor" and me.json()["role"] == "auditor"
    assert me.json()["scopes"] == ["audit", "read"]
    assert me.headers["X-RateLimit-Limit"] == "1000"
    status = api.client.get("/status").json()
    assert (
        status["phase"] == "serving" and status["dependencies"]["redis"] is True
    )


def test_database_outage_makes_the_gateway_unready(api: Api) -> None:
    api.h.database_up = False
    assert api.client.get("/readyz").status_code == 503


@pytest.mark.parametrize(
    ("path", "method", "key", "expected"),
    [
        ("/v1/me", "get", None, 401),
        ("/v1/me", "get", "ssk_nope", 401),
        ("/v1/queue", "get", "ingest", 403),
        ("/v1/ingest", "post", "reader", 403),
        ("/v1/reviews", "post", "reader", 403),
        ("/v1/reviews?decision_event_id=" + str(uuid4()), "get", "reader", 403),
        ("/v1/metrics/summary", "get", "ingest", 403),
        ("/v1/models", "get", "ingest", 403),
    ],
)
def test_scopes_are_enforced(
    api: Api,
    keys: dict[str, str],
    path: str,
    method: str,
    key: str | None,
    expected: int,
) -> None:
    headers = {"X-API-Key": keys.get(key, key)} if key else {}
    if method == "get":
        response = api.client.get(path, headers=headers)
    else:
        response = api.client.post(path, headers=headers, json={})
    assert response.status_code == expected


def test_rate_limits_answer_429_with_retry_after(h: Harness) -> None:
    key = h.key("tight", {"read"}, rate_limit=2)
    with TestClient(h.app()) as client:
        codes = [
            client.get("/v1/me", headers={"X-API-Key": key}) for _ in range(3)
        ]
    assert [r.status_code for r in codes] == [200, 200, 429]
    assert codes[1].headers["X-RateLimit-Remaining"] == "0"
    assert int(codes[2].headers["Retry-After"]) >= 1


def test_a_rate_limiter_outage_fails_open_or_closed_as_configured() -> None:
    for fail_open, expected in ((True, 200), (False, 503)):
        h = Harness(rate_limit_fail_open=fail_open)
        h.redis.connection_pool.connection_kwargs["server"].connected = False
        key = h.key("ui", {"read"})
        with TestClient(h.app()) as client:
            assert (
                client.get("/v1/me", headers={"X-API-Key": key}).status_code
                == expected
            )


# -- ingestion ----------------------------------------------------------------------------


def test_text_ingestion_publishes_a_content_event(
    api: Api, keys: dict[str, str]
) -> None:
    cid = uuid4()
    response = api.post(
        "/v1/ingest",
        keys["ingest"],
        json={
            "text": "hello",
            "content_id": str(cid),
            "content_version": 2,
            "metadata": {"lang": "en"},
        },
    )
    assert response.status_code == 202, response.json()
    body = response.json()
    assert body["idempotency_key"] == f"{cid}:2"
    assert body["status_url"] == f"/v1/decisions/{cid}"
    [message] = api.h.backend.on("content.raw")
    event = parse(ContentEvent, message["value"])
    assert event.source == "api" and event.payload.text == "hello"
    assert event.payload.metadata == {"lang": "en", "api_client": "ingest"}
    assert message["key"] == str(cid).encode()


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"text": ""},
        {"text": "x" * 10_001},
        {"text": "x", "extra": 1},
        {"text": "x", "content_version": 0},
    ],
)
def test_invalid_text_ingestion_is_rejected(
    api: Api, keys: dict[str, str], body: dict[str, Any]
) -> None:
    assert api.post("/v1/ingest", keys["ingest"], json=body).status_code == 422
    assert api.h.backend.on("content.raw") == []


def test_image_ingestion_stores_the_upload_and_publishes(
    api: Api, keys: dict[str, str]
) -> None:
    response = api.post(
        "/v1/ingest/image",
        keys["ingest"],
        files={
            "file": ("x.png", PNG, "text/plain")
        },  # the declared type is ignored
    )
    assert response.status_code == 202, response.json()
    cid = response.json()["content_id"]
    [(key, (data, mime))] = api.h.media.objects.items()
    assert key == f"api/{cid}/1.png" and data == PNG and mime == "image/png"
    [message] = api.h.backend.on("content.raw")
    event = parse(ContentEvent, message["value"])
    assert event.content_type == "image"
    assert event.payload.media_ref == f"s3://raw-media/api/{cid}/1.png"


def test_bad_images_are_rejected(api: Api, keys: dict[str, str]) -> None:
    svg = api.post(
        "/v1/ingest/image", keys["ingest"], files={"file": ("x.svg", b"<svg/>")}
    )
    big = api.post(
        "/v1/ingest/image",
        keys["ingest"],
        files={"file": ("x.png", PNG + b"0" * 5 * 1024 * 1024)},
    )
    assert svg.status_code == 415 and big.status_code == 413
    assert api.h.media.objects == {} and api.h.backend.on("content.raw") == []


def test_ingestion_reports_storage_and_broker_outages(
    api: Api, keys: dict[str, str]
) -> None:
    api.h.media.down = True
    assert (
        api.post(
            "/v1/ingest/image", keys["ingest"], files={"file": ("x.png", PNG)}
        ).status_code
        == 503
    )
    api.h.backend.fail_next = 1_000
    assert (
        api.post("/v1/ingest", keys["ingest"], json={"text": "x"}).status_code
        == 503
    )


# -- decisions and the queue ----------------------------------------------------------------


def test_decision_lookup_returns_the_newest_revision_with_content(
    api: Api, keys: dict[str, str]
) -> None:
    older = make_decision(minutes_ago=5)
    newer = older.model_copy(
        update={
            "event_id": uuid4(),
            "decision": "block",
            "decided_at": utcnow(),
        }
    )
    api.h.audit.add_decision(older, text="old text")
    api.h.audit.add_decision(newer, text="new text")
    body = api.get(f"/v1/decisions/{older.content_id}", keys["reader"]).json()
    assert body["event_id"] == str(newer.event_id)
    assert body["decision"] == body["effective_decision"] == "block"
    assert body["content"] == {
        "type": "text",
        "source": "api",
        "text": "new text",
        "media_url": None,
        "occurred_at": body["content"]["occurred_at"],
    }
    assert (
        body["review_state"] == "unreviewed" and body["latest_review"] is None
    )
    assert (
        api.get(f"/v1/decisions/{uuid4()}", keys["reader"]).status_code == 404
    )


def test_the_queue_pages_oldest_first_and_filters(
    api: Api, keys: dict[str, str]
) -> None:
    pending = [make_decision(minutes_ago=10 - i) for i in range(5)]
    for d in pending:
        api.h.audit.add_decision(d)
    api.h.audit.add_decision(make_decision("block"))
    api.h.audit.add_decision(
        make_decision(minutes_ago=1, cv=True),
        content_type="image",
        text=None,
        media_ref="s3://raw-media/a.png",
    )

    seen: list[str] = []
    cursor = None
    while True:
        params: dict[str, Any] = {"limit": 2, "content_type": "text"}
        if cursor:
            params["cursor"] = cursor
        page = api.get("/v1/queue", keys["reader"], params=params).json()
        seen += [i["event_id"] for i in page["items"]]
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert seen == [str(d.event_id) for d in pending]

    images = api.get(
        "/v1/queue", keys["reader"], params={"content_type": "image"}
    ).json()
    [image] = images["items"]
    assert image["content"]["media_url"] == f"/v1/media/{image['event_id']}"
    blocks = api.get(
        "/v1/queue", keys["reader"], params={"decision": "block"}
    ).json()
    assert len(blocks["items"]) == 1
    newest = api.get(
        "/v1/queue", keys["reader"], params={"order": "newest", "limit": 1}
    ).json()
    assert newest["items"][0]["content"]["type"] == "image"
    for bad in (
        {"state": "nope"},
        {"decision": "maybe"},
        {"cursor": "garbage!"},
        {"limit": 0},
    ):
        assert (
            api.get("/v1/queue", keys["reader"], params=bad).status_code == 422
        )


# -- reviews --------------------------------------------------------------------------------


def review(
    api: Api,
    key: str,
    decision: Decision,
    action: str,
    expected: UUID | None,
    **kw: Any,
) -> Any:
    return api.post(
        "/v1/reviews",
        key,
        json={
            "decision_event_id": str(decision.event_id),
            "action": action,
            "expected_review_id": str(expected) if expected else None,
            **kw,
        },
    )


def test_an_overturn_is_stored_published_and_fanned_out(
    api: Api, keys: dict[str, str]
) -> None:
    d = make_decision("block")
    api.h.audit.add_decision(d)
    response = review(
        api,
        keys["auditor"],
        d,
        "overturn",
        None,
        final_decision="allow",
        note="sarcasm",
    )
    assert response.status_code == 201, response.json()
    body = response.json()
    assert body["decision"]["effective_decision"] == "allow"
    assert body["decision"]["review_state"] == "overturned"
    assert body["review"]["reviewer_role"] == "auditor"
    assert body["review"]["previous_review_id"] is None

    [message] = api.h.backend.on("content.audit")
    event = parse(AuditEvent, message["value"])
    assert event.action == "overturn" and event.final_decision == "allow"
    assert event.reviewer.id == body["review"]["reviewer_id"]
    assert message["key"] == str(d.content_id).encode()
    [(channel, fanout)] = api.h.broker.published
    assert channel == "safestream:reviews" and fanout["type"] == "review"
    assert fanout["data"]["reviewer_role"] == "auditor"
    assert event.reviewer.id not in str(fanout)  # roles, never identities

    history = api.get(
        "/v1/reviews",
        keys["auditor"],
        params={"decision_event_id": str(d.event_id)},
    )
    assert [r["action"] for r in history.json()] == ["overturn"]


def test_reviews_on_a_stale_view_conflict(
    api: Api, keys: dict[str, str]
) -> None:
    d = make_decision("block")
    api.h.audit.add_decision(d)
    first = review(api, keys["auditor"], d, "escalate", None)
    assert first.status_code == 201
    late = review(api, keys["auditor2"], d, "confirm", None)
    assert late.status_code == 409
    detail = late.json()["detail"]
    assert detail["decision"]["review_state"] == "escalated"
    # Escalated items go to a supervisor.
    assert (
        review(
            api,
            keys["auditor"],
            d,
            "confirm",
            UUID(first.json()["review"]["event_id"]),
        ).status_code
        == 403
    )
    resolved = review(
        api,
        keys["supervisor"],
        d,
        "confirm",
        UUID(first.json()["review"]["event_id"]),
    )
    assert resolved.status_code == 201
    assert (
        resolved.json()["review"]["previous_review_id"]
        == first.json()["review"]["event_id"]
    )
    assert len(api.h.backend.on("content.audit")) == 2


def test_a_retried_review_is_idempotent(api: Api, keys: dict[str, str]) -> None:
    d = make_decision("allow", category=None)
    api.h.audit.add_decision(d)
    rid = str(uuid4())
    first = review(api, keys["auditor"], d, "confirm", None, review_id=rid)
    again = review(api, keys["auditor"], d, "confirm", None, review_id=rid)
    assert (first.status_code, again.status_code) == (201, 200)
    assert again.json()["review"]["event_id"] == rid
    assert len(api.h.backend.on("content.audit")) == 1
    assert len(api.h.broker.published) == 1


def test_role_and_payload_rules_apply(api: Api, keys: dict[str, str]) -> None:
    d = make_decision()
    api.h.audit.add_decision(d)
    assert (
        review(api, keys["supervisor"], d, "escalate", None).status_code == 422
    )
    assert review(api, keys["auditor"], d, "overturn", None).status_code == 422
    assert (
        review(
            api, keys["auditor"], d, "confirm", None, final_decision="allow"
        ).status_code
        == 422
    )
    # A review_required verdict is resolved, not confirmed.
    assert review(api, keys["auditor"], d, "confirm", None).status_code == 422
    unknown = make_decision()
    assert (
        review(api, keys["auditor"], unknown, "confirm", None).status_code
        == 404
    )
    bad = api.post(
        "/v1/reviews",
        keys["auditor"],
        json={"decision_event_id": str(d.event_id), "action": "confirm"},
    )
    assert (
        bad.status_code == 422
    )  # expected_review_id is required, even as null
    assert api.h.backend.on("content.audit") == []


def test_a_lost_broker_is_answered_with_503_instead_of_silence() -> None:
    h = Harness(publish_timeout_s=0.05)
    ingest = h.key("in", {"ingest"})
    auditor = h.key("aud", {"read", "audit"}, "auditor")
    d = make_decision("block")
    h.audit.add_decision(d)
    with TestClient(h.app()) as client:
        h.backend.down = True
        answer = client.post(
            "/v1/ingest", headers={"X-API-Key": ingest}, json={"text": "x"}
        )
        assert answer.status_code == 503
        answer = client.post(
            "/v1/reviews",
            headers={"X-API-Key": auditor},
            json={
                "decision_event_id": str(d.event_id),
                "action": "confirm",
                "expected_review_id": None,
            },
        )
        assert answer.status_code == 503
        assert h.audit.reviews.get(d.event_id, []) == []
        assert client.get("/readyz").status_code == 503
        # Reading still works.
        queue = client.get("/v1/queue", headers={"X-API-Key": auditor})
        assert queue.status_code == 200


def test_a_failed_audit_publish_records_nothing(
    api: Api, keys: dict[str, str]
) -> None:
    d = make_decision("block")
    api.h.audit.add_decision(d)
    api.h.backend.fail_next = 1_000
    assert review(api, keys["auditor"], d, "confirm", None).status_code == 503
    assert api.h.audit.reviews.get(d.event_id, []) == []
    api.h.backend.fail_next = 0
    assert review(api, keys["auditor"], d, "confirm", None).status_code == 201


def test_fanout_outage_does_not_fail_a_review(
    api: Api, keys: dict[str, str]
) -> None:
    d = make_decision("block")
    api.h.audit.add_decision(d)
    api.h.broker.fail = True
    assert review(api, keys["auditor"], d, "confirm", None).status_code == 201


# -- explanations and media --------------------------------------------------------------------


def test_explanations_use_the_decision_text_category_and_model(
    api: Api, keys: dict[str, str]
) -> None:
    d = make_decision(category="insult")
    api.h.audit.add_decision(d, text="you are an idiot")
    body = api.get(f"/v1/explanations/{d.event_id}", keys["reader"]).json()
    assert body["category"] == "insult" and body["decision_event_id"] == str(
        d.event_id
    )
    assert [s["start"] for s in body["spans"]] == [0, 4, 8, 11]
    assert api.h.explainer.calls == [("you are an idiot", "insult", "rev1")]
    api.get(
        f"/v1/explanations/{d.event_id}",
        keys["reader"],
        params={"category": "toxic"},
    )
    assert api.h.explainer.calls[-1][1] == "toxic"
    api.h.explainer.down = True
    assert (
        api.get(f"/v1/explanations/{d.event_id}", keys["reader"]).status_code
        == 503
    )


def test_images_cannot_be_explained_and_are_served_safely(
    api: Api, keys: dict[str, str]
) -> None:
    d = make_decision(cv=True)
    api.h.media.objects["2026/a.png"] = (PNG, "image/png")
    api.h.audit.add_decision(
        d,
        content_type="image",
        text=None,
        media_ref="s3://raw-media/2026/a.png",
    )
    assert (
        api.get(f"/v1/explanations/{d.event_id}", keys["reader"]).status_code
        == 409
    )
    image = api.get(f"/v1/media/{d.event_id}", keys["reader"])
    assert image.status_code == 200 and image.content == PNG
    assert image.headers["content-type"] == "image/png"
    assert image.headers["x-content-type-options"] == "nosniff"
    assert "sandbox" in image.headers["content-security-policy"]
    text_only = make_decision()
    api.h.audit.add_decision(text_only)
    assert (
        api.get(f"/v1/media/{text_only.event_id}", keys["reader"]).status_code
        == 404
    )
    missing = make_decision(cv=True)
    api.h.audit.add_decision(
        missing,
        content_type="image",
        text=None,
        media_ref="s3://raw-media/gone.png",
    )
    assert (
        api.get(f"/v1/media/{missing.event_id}", keys["reader"]).status_code
        == 404
    )


# -- search and metrics -----------------------------------------------------------------------


def unit(*xs: float) -> list[float]:
    norm = math.sqrt(sum(x * x for x in xs))
    return [x / norm for x in xs]


def test_search_ranks_and_filters_by_model_version(
    api: Api, keys: dict[str, str]
) -> None:
    store = api.h.store
    a, b = (
        ContentEvent.new_text("a", source="jigsaw"),
        ContentEvent.new_text("b", source="api"),
    )

    async def fill() -> None:
        await store.ensure_collection(4)
        await store.upsert(
            a, unit(1, 0, 0, 0), model_version="v1", decision=None
        )
        await store.upsert(
            b, unit(1, 0.3, 0, 0), model_version="v1", decision=None
        )
        await store.upsert(
            ContentEvent.new_text("c", source="api"),
            unit(1, 0, 0, 0),
            model_version="v0",
            decision=None,
        )

    asyncio.run(fill())
    api.h.embedder.vectors["threat"] = unit(1, 0, 0, 0)
    body = api.get(
        "/v1/search", keys["reader"], params={"q": " threat "}
    ).json()
    assert body["query"] == "threat" and body["model"] == {
        "name": "mini",
        "version": "v1",
    }
    assert [r["content_id"] for r in body["results"]] == [
        str(a.content_id),
        str(b.content_id),
    ]
    assert "text" not in body["results"][0]
    filtered = api.get(
        "/v1/search", keys["reader"], params={"q": "threat", "source": "api"}
    ).json()
    assert [r["content_id"] for r in filtered["results"]] == [str(b.content_id)]
    for bad in (
        {},
        {"q": " "},
        {"q": "x" * 1001},
        {"q": "x", "limit": 51},
        {"q": "x", "decision": "maybe"},
    ):
        assert (
            api.get("/v1/search", keys["reader"], params=bad).status_code == 422
        )
    api.h.embedder.down = True
    assert (
        api.get(
            "/v1/search", keys["reader"], params={"q": "threat"}
        ).status_code
        == 503
    )


def test_metrics_summary_passes_the_window(
    api: Api, keys: dict[str, str]
) -> None:
    body = api.get(
        "/v1/metrics/summary", keys["reader"], params={"window_minutes": 15}
    ).json()
    assert body["window_minutes"] == 15 and api.h.metrics_calls == [15]
    assert (
        api.get(
            "/v1/metrics/summary", keys["reader"], params={"window_minutes": 0}
        ).status_code
        == 422
    )
