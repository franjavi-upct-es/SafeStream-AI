# services/api-gateway/api_gateway/embedding_client.py
"""Client for embedding-worker's internal `POST /v1/embed`.

Queries are embedded by the same process and model that indexes content,
so query and index vectors always share a space; the returned model version
is the filter applied to the search.
"""

from dataclasses import dataclass

import httpx
from opentelemetry import propagate

from safestream_common.schemas import ModelRef


class EmbeddingUnavailable(RuntimeError):
    """The embedding service is down, loading, or answered unexpectedly."""


@dataclass(frozen=True, slots=True)
class Embedding:
    model: ModelRef
    vector: list[float]


class EmbeddingClient:
    def __init__(self, client: httpx.AsyncClient, token: str) -> None:
        self._client = client
        self._headers = {"Authorization": f"Bearer {token}"}

    async def embed(self, text: str) -> Embedding:
        headers = dict(self._headers)
        propagate.inject(headers)  # traceparent: one trace across services
        try:
            response = await self._client.post(
                "/v1/embed", json={"texts": [text]}, headers=headers
            )
        except httpx.HTTPError as exc:
            raise EmbeddingUnavailable(
                f"embedding service unreachable: {exc}"
            ) from exc
        if response.status_code != 200:
            raise EmbeddingUnavailable(
                f"embedding service answered {response.status_code}"
            )
        body = response.json()
        try:
            model = ModelRef.model_validate(body["model"])
            [vector] = body["vectors"]
        except (KeyError, TypeError, ValueError) as exc:
            raise EmbeddingUnavailable("malformed embedding response") from exc
        return Embedding(model=model, vector=[float(x) for x in vector])

    async def ready(self) -> bool:
        try:
            response = await self._client.get("/readyz")
        except httpx.HTTPError:
            return False
        return response.status_code == 200

    async def close(self) -> None:
        await self._client.aclose()
