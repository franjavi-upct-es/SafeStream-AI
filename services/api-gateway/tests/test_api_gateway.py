# services/api-gateway/tests/test_api_gateway.py
"""Auth, settings and /v1/search against in-process Qdrant and a fake embedder."""

import asyncio
import logging
import math
import os
from collections.abc import Iterator
from typing import Any
from uuid import uuid4

import httpx
import pytest
from fastapi.testclient import TestClient
from opentelemetry.sdk.trace import TracerProvider
from pydantic import SecretStr, ValidationError
from qdrant_client import AsyncQdrantClient

from api_gateway.app import create_app
from api_gateway.auth import KeyRing, hash_key, new_key, parse_clients
from api_gateway.config import (
    AppSettings,
    EmbeddingServiceSettings,
    GatewaySettings,
)
from api_gateway.embedding_client import (
    Embedding,
    EmbeddingClient,
    EmbeddingUnavailable,
)
from api_gateway.keys import entry
from api_gateway.keys import main as keys_main
from safestream_common.config import QdrantSettings, ServiceSettings
from safestream_common.schemas import (
    ContentEvent,
    Decision,
    ModelRef,
    Thresholds,
    utcnow,
)
from safestream_vectors.store import VectorStore

pytestmark = pytest.mark.filterwarnings(
    "ignore:Payload indexes have no effect:UserWarning"
)

READ_KEY, INGEST_KEY, ADMIN_KEY = new_key(), new_key(), new_key()
MODEL = ModelRef(name="mini", version="v1")


@pytest.fixture(autouse=True)
def _reset_logging() -> Iterator[None]:
    yield
    logging.getLogger().handlers = []


def unit(*xs: float) -> list[float]:
    norm = math.sqrt(sum(x * x for x in xs))
    return [x / norm for x in xs]


class FakeEmbedder:
    """Maps query text to fixed vectors; `down` simulates an outage."""

    def __init__(self, vectors: dict[str, list[float]]) -> None:
        self.vectors = vectors
        self.down = False
        self.queries: list[str] = []

    async def embed(self, text: str) -> Embedding:
        if self.down:
            raise EmbeddingUnavailable("down")
        self.queries.append(text)
        return Embedding(model=MODEL, vector=self.vectors[text])

    async def ready(self) -> bool:
        return not self.down

    async def close(self) -> None:
        return None


def settings() -> AppSettings:
    keys = ",".join(
        [
            entry("ui", ["read"], READ_KEY),
            entry("ingestor", ["ingest"], INGEST_KEY),
            entry("ops", ["admin"], ADMIN_KEY),
        ]
    )
    return AppSettings(
        service=ServiceSettings(service_name="api-gateway"),
        gateway=GatewaySettings(http_port=8000, api_keys=SecretStr(keys)),
        embedding=EmbeddingServiceSettings(
            url="http://embedding-worker:8080", token=SecretStr("e" * 32)
        ),
        qdrant=QdrantSettings(
            url="http://unused:6333", api_key=SecretStr("ro")
        ),
    )


def verdict(
    event: ContentEvent, decision: str, category: str | None
) -> Decision:
    return Decision(
        event_id=uuid4(),
        content_id=event.content_id,
        idempotency_key=event.idempotency_key,
        decision=decision,  # type: ignore[arg-type]
        reason="threshold",
        category=category,
        score=0.9 if category else None,
        scores={category: 0.9} if category else {},
        thresholds=Thresholds(review=0.35, block=0.75),
        policy_version="p-1",
        model_versions=[],
        missing_workers=[],
        decided_at=utcnow(),
    )


@pytest.fixture
def indexed() -> tuple[VectorStore, list[ContentEvent]]:
    store = VectorStore(AsyncQdrantClient(location=":memory:"), "embeddings")
    events = [
        ContentEvent.new_text("a", source="jigsaw"),
        ContentEvent.new_text("b", source="api"),
        ContentEvent.new_text("c", source="api"),
        ContentEvent.new_text("d", source="api"),
    ]
    rows: list[tuple[list[float], Decision | None, str]] = [
        (unit(1, 0, 0, 0), verdict(events[0], "block", "threat"), "v1"),
        (unit(1, 0.2, 0, 0), verdict(events[1], "allow", None), "v1"),
        (unit(1, 0.4, 0, 0), None, "v1"),
        (unit(1, 0, 0, 0), verdict(events[3], "block", "threat"), "v0"),
    ]

    async def fill() -> None:
        await store.ensure_collection(4)
        for event, (vector, decision, version) in zip(
            events, rows, strict=True
        ):
            await store.upsert(
                event, vector, model_version=version, decision=decision
            )

    asyncio.run(fill())
    return store, events


def client(store: VectorStore, embedder: FakeEmbedder) -> TestClient:
    return TestClient(
        create_app(
            settings(),
            vector_store=store,
            embedder=embedder,
            tracer_provider=TracerProvider(),
        )
    )


# -- keys ------------------------------------------------------------------------------


def test_key_entries_parse_and_authenticate() -> None:
    key = new_key()
    assert key.startswith("ssk_") and len(key) > 40
    ring = KeyRing(
        parse_clients(f" ui:read:{hash_key(key)} , ,ops:admin+read:{'a' * 64}")
    )
    assert len(ring) == 2
    found = ring.authenticate(key)
    assert (
        found is not None and found.name == "ui" and found.scopes == {"read"}
    )
    assert ring.authenticate("ssk_wrong") is None
    assert ring.authenticate(None) is None and ring.authenticate("") is None


@pytest.mark.parametrize(
    "raw",
    [
        "ui:read",
        f"UI:read:{'a' * 64}",
        f"ui:write:{'a' * 64}",
        f"ui::{'a' * 64}",
        "ui:read:not-a-hash",
        f"ui:read:{'A' * 64}",
        f"ui:read:{'a' * 64},ui:admin:{'b' * 64}",
        f"ui:read:{'a' * 64},ops:admin:{'a' * 64}",
    ],
)
def test_invalid_key_entries_are_rejected(raw: str) -> None:
    with pytest.raises(ValueError):
        parse_clients(raw)


def test_settings_need_at_least_one_key_and_a_long_embedding_token() -> None:
    for name in ("GATEWAY_HTTP_PORT", "GATEWAY_API_KEYS"):
        os.environ.pop(name, None)
    with pytest.raises(ValidationError):
        GatewaySettings(http_port=8000, api_keys=SecretStr(" , "))
    with pytest.raises(ValidationError):
        EmbeddingServiceSettings(url="http://x", token=SecretStr("short"))
    with pytest.raises(ValidationError):
        EmbeddingServiceSettings(url="ftp://x", token=SecretStr("e" * 32))


def test_keys_cli_prints_a_working_entry(
    capsys: pytest.CaptureFixture[str],
) -> None:
    keys_main(["--name", "ui", "--scopes", "read"])
    out = dict(
        line.split(":", 1)
        for line in capsys.readouterr().out.strip().splitlines()
    )
    key, line = out["key"].strip(), out["entry"].strip()
    found = KeyRing(parse_clients(line)).authenticate(key)
    assert found is not None and found.name == "ui"


# -- /v1/search ---------------------------------------------------------------------------


def test_search_requires_a_key_with_the_read_scope(
    indexed: tuple[VectorStore, list[ContentEvent]],
) -> None:
    store, _ = indexed
    embedder = FakeEmbedder({"q": unit(1, 0, 0, 0)})
    with client(store, embedder) as c:
        missing = c.get("/v1/search", params={"q": "q"})
        wrong = c.get(
            "/v1/search", params={"q": "q"}, headers={"X-API-Key": "nope"}
        )
        scope = c.get(
            "/v1/search", params={"q": "q"}, headers={"X-API-Key": INGEST_KEY}
        )
        admin = c.get(
            "/v1/search", params={"q": "q"}, headers={"X-API-Key": ADMIN_KEY}
        )
    assert missing.status_code == 401 and wrong.status_code == 401
    assert scope.status_code == 403
    assert admin.status_code == 200
    assert embedder.queries == ["q"]  # rejected requests never reach the model


def test_search_ranks_filters_and_never_mixes_model_versions(
    indexed: tuple[VectorStore, list[ContentEvent]],
) -> None:
    store, events = indexed
    embedder = FakeEmbedder({"threat": unit(1, 0, 0, 0)})
    auth = {"X-API-Key": READ_KEY}
    with client(store, embedder) as c:
        everything = c.get(
            "/v1/search", params={"q": " threat "}, headers=auth
        )
        blocked = c.get(
            "/v1/search",
            params={"q": "threat", "decision": "block"},
            headers=auth,
        )
        by_source = c.get(
            "/v1/search", params={"q": "threat", "source": "api"}, headers=auth
        )
        top = c.get(
            "/v1/search", params={"q": "threat", "limit": 1}, headers=auth
        )
        close = c.get(
            "/v1/search",
            params={"q": "threat", "min_similarity": 0.99},
            headers=auth,
        )
        ready = c.get("/readyz")

    assert ready.status_code == 200, ready.json()
    body = everything.json()
    assert everything.status_code == 200
    assert body["query"] == "threat"
    assert body["model"] == {"name": "mini", "version": "v1"}
    ids = [r["content_id"] for r in body["results"]]
    # events[3] has the identical vector but an older model: excluded.
    assert ids == [str(e.content_id) for e in events[:3]]
    first = body["results"][0]
    assert first["decision"] == "block" and first["category"] == "threat"
    assert first["similarity"] == pytest.approx(1.0)
    assert first["source"] == "jigsaw" and first["content_type"] == "text"
    assert first["policy_version"] == "p-1"
    assert body["results"][2]["decision"] == "pending"
    assert "text" not in first  # content never leaves through search

    assert [r["content_id"] for r in blocked.json()["results"]] == [
        str(events[0].content_id)
    ]
    assert [r["content_id"] for r in by_source.json()["results"]] == [
        str(events[1].content_id),
        str(events[2].content_id),
    ]
    assert len(top.json()["results"]) == 1
    assert [r["content_id"] for r in close.json()["results"]] == [
        str(events[0].content_id)
    ]


@pytest.mark.parametrize(
    "params",
    [
        {},
        {"q": ""},
        {"q": "   "},
        {"q": "x" * 1001},
        {"q": "x", "limit": 0},
        {"q": "x", "limit": 51},
        {"q": "x", "decision": "maybe"},
        {"q": "x", "min_similarity": 2},
    ],
)
def test_invalid_search_parameters_are_rejected(
    indexed: tuple[VectorStore, list[ContentEvent]], params: dict[str, Any]
) -> None:
    store, _ = indexed
    with client(store, FakeEmbedder({})) as c:
        response = c.get(
            "/v1/search", params=params, headers={"X-API-Key": READ_KEY}
        )
    assert response.status_code == 422


def test_search_dependencies_down_give_503_but_the_gateway_stays_ready(
    indexed: tuple[VectorStore, list[ContentEvent]],
) -> None:
    store, _ = indexed
    embedder = FakeEmbedder({"q": unit(1, 0, 0, 0)})
    embedder.down = True
    with client(store, embedder) as c:
        response = c.get(
            "/v1/search", params={"q": "q"}, headers={"X-API-Key": READ_KEY}
        )
        ready = c.get("/readyz")
        status = c.get("/status").json()
    assert response.status_code == 503
    assert ready.status_code == 200
    assert status["search"] == {"collection": True, "embedding_service": False}


def test_missing_collection_shows_in_status_and_search_is_503() -> None:
    store = VectorStore(AsyncQdrantClient(location=":memory:"), "absent")
    with client(store, FakeEmbedder({"q": unit(1, 0, 0, 0)})) as c:
        ready = c.get("/readyz")
        status = c.get("/status").json()
        response = c.get(
            "/v1/search", params={"q": "q"}, headers={"X-API-Key": READ_KEY}
        )
    assert ready.status_code == 200
    assert status["search"]["collection"] is False
    assert response.status_code == 503


# -- embedding client ----------------------------------------------------------------------


async def test_embedding_client_sends_the_token_and_parses_vectors() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if request.url.path == "/readyz":
            return httpx.Response(200, json={"status": "ready"})
        return httpx.Response(
            200,
            json={
                "model": {"name": "mini", "version": "v1"},
                "dimension": 2,
                "vectors": [[0.6, 0.8]],
            },
        )

    client = EmbeddingClient(
        httpx.AsyncClient(
            base_url="http://e", transport=httpx.MockTransport(handler)
        ),
        "secret-token",
    )
    embedding = await client.embed("hello")
    assert embedding.model == MODEL and embedding.vector == [0.6, 0.8]
    assert await client.ready() is True
    assert seen[0].headers["authorization"] == "Bearer secret-token"
    assert seen[0].read() == b'{"texts":["hello"]}'
    await client.close()


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(503, json={"detail": "model loading"}),
        httpx.Response(200, json={"vectors": [[1.0]]}),
        httpx.Response(
            200, json={"model": {"name": "m", "version": "v"}, "vectors": []}
        ),
    ],
)
async def test_embedding_client_errors_are_unavailable(
    response: httpx.Response,
) -> None:
    client = EmbeddingClient(
        httpx.AsyncClient(
            base_url="http://e",
            transport=httpx.MockTransport(lambda _: response),
        ),
        "t",
    )
    with pytest.raises(EmbeddingUnavailable):
        await client.embed("x")
    await client.close()


async def test_unreachable_embedding_service_is_unavailable_and_unready() -> (
    None
):
    def refuse(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    client = EmbeddingClient(
        httpx.AsyncClient(
            base_url="http://e", transport=httpx.MockTransport(refuse)
        ),
        "t",
    )
    with pytest.raises(EmbeddingUnavailable):
        await client.embed("x")
    assert await client.ready() is False
    await client.close()
