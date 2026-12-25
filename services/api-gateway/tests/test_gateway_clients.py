# services/api-gateway/tests/test_gateway_clients.py
"""Clients of the internal worker endpoints: embedding and explanations."""

import json
from typing import Any

import httpx
import pytest

from api_gateway.embedding_client import EmbeddingClient, EmbeddingUnavailable
from api_gateway.explain_client import ExplainClient, ExplainUnavailable
from safestream_common.schemas import ModelRef

MODEL = ModelRef(name="mini", version="v1")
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


# -- explain client --------------------------------------------------------------------


class DictCache:
    def __init__(self) -> None:
        self.rows: dict[str, bytes] = {}

    async def get(self, key: str) -> bytes | None:
        return self.rows.get(key)

    async def set(self, key: str, value: bytes, *, ttl_s: int) -> None:
        self.rows[key] = value


def explain_handler(seen: list[httpx.Request], version: str = "rev1") -> Any:
    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(
            200,
            json={
                "model": {"name": "nlp", "version": version},
                "category": "toxic",
                "score": 0.9,
                "spans": [{"start": 0, "end": 3, "weight": 0.5}],
                "truncated": False,
            },
        )

    return handler


async def test_explanations_are_cached_per_text_category_and_model() -> None:
    seen: list[httpx.Request] = []
    cache = DictCache()
    client = ExplainClient(
        httpx.AsyncClient(
            base_url="http://n",
            transport=httpx.MockTransport(explain_handler(seen)),
        ),
        "token-token",
        cache=cache,
    )
    first = await client.explain(
        "you idiot", category="toxic", model_version="rev1"
    )
    again = await client.explain(
        "you idiot", category="toxic", model_version="rev1"
    )
    assert first == again and len(seen) == 1
    assert seen[0].headers["authorization"] == "Bearer token-token"
    assert json.loads(seen[0].read()) == {
        "text": "you idiot",
        "category": "toxic",
    }
    await client.explain("you idiot", category="insult", model_version="rev1")
    await client.explain("you idiot", category="toxic", model_version="rev2")
    assert len(seen) == 3
    await client.close()


async def test_results_of_another_model_version_are_not_cached() -> None:
    seen: list[httpx.Request] = []
    cache = DictCache()
    client = ExplainClient(
        httpx.AsyncClient(
            base_url="http://n",
            transport=httpx.MockTransport(
                explain_handler(seen, version="newer")
            ),
        ),
        "t",
        cache=cache,
    )
    await client.explain("x", category=None, model_version="rev1")
    assert cache.rows == {}
    assert json.loads(seen[0].read()) == {"text": "x"}
    await client.close()


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(503),
        httpx.Response(200, json={"nope": 1}),
        httpx.Response(200, json=[]),
    ],
)
async def test_explain_errors_are_unavailable(
    response: httpx.Response,
) -> None:
    client = ExplainClient(
        httpx.AsyncClient(
            base_url="http://n",
            transport=httpx.MockTransport(lambda _: response),
        ),
        "t",
    )
    with pytest.raises(ExplainUnavailable):
        await client.explain("x", category=None, model_version="v")
    await client.close()
