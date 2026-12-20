# services/api-gateway/api_gateway/app.py
"""The public HTTP API (Phase 3: semantic search).

    GET /healthz      liveness
    GET /readyz       Qdrant reachable
    GET /status       search dependencies: collection, embedding service
    GET /v1/search    semantic search over moderated content (scope `read`)

Search depends on the `ml` profile (embedding-worker creates the collection
and embeds queries). Without it the gateway stays ready and search answers
503: readiness means "can serve its other routes", and Phase 4 adds routes
(ingestion, decision lookup) that need neither.

Search embeds the query through embedding-worker, then queries Qdrant with
the read-only key, filtered to vectors of the same model version. Results
carry identifiers, scores and verdicts, never the content text.
"""

import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Annotated, Any, Protocol
from uuid import UUID

import httpx
from fastapi import (
    Depends,
    FastAPI,
    HTTPException,
    Query,
    Request,
    Security,
    status,
)
from fastapi.security import APIKeyHeader
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from pydantic import BaseModel

from api_gateway.auth import ApiClient, KeyRing, Scope
from api_gateway.config import AppSettings
from api_gateway.embedding_client import EmbeddingClient, EmbeddingUnavailable
from safestream_common.health import ReadinessCheck, build_health_router
from safestream_common.logging import configure_logging, get_logger
from safestream_common.schemas import ModelRef
from safestream_common.tracing import configure_tracing
from safestream_vectors.store import (
    SearchHit,
    StoredDecision,
    VectorStore,
    create_client,
)

_log = get_logger(__name__)


class Embedder(Protocol):
    async def embed(self, text: str) -> Any: ...

    async def ready(self) -> bool: ...

    async def close(self) -> None: ...


class SearchResult(BaseModel):
    content_id: UUID
    similarity: float
    decision: StoredDecision
    category: str | None
    source: str
    content_type: str
    created_at: datetime
    policy_version: str | None


class SearchResponse(BaseModel):
    query: str
    model: ModelRef
    took_ms: float
    results: list[SearchResult]


def _result(hit: SearchHit) -> SearchResult:
    return SearchResult(
        content_id=hit.content_id,
        similarity=hit.similarity,
        decision=hit.decision,
        category=hit.category,
        source=hit.source,
        content_type=hit.content_type,
        created_at=hit.created_at,
        policy_version=hit.policy_version,
    )


def create_app(
    settings: AppSettings,
    *,
    vector_store: VectorStore | None = None,
    embedder: Embedder | None = None,
    tracer_provider: TracerProvider | None = None,
) -> FastAPI:
    """Production passes only settings; tests inject Qdrant and the embedder."""
    g = settings.gateway
    keys = KeyRing(g.clients())
    checks: dict[str, ReadinessCheck] = {}

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        service = settings.service
        configure_logging(service.service_name, service.log_level)
        provider = tracer_provider or configure_tracing(service)
        app.state.tracer = provider.get_tracer(service.service_name)
        store = vector_store or VectorStore(
            create_client(settings.qdrant), settings.qdrant.collection
        )
        client = embedder or EmbeddingClient(
            httpx.AsyncClient(
                base_url=settings.embedding.url,
                timeout=settings.embedding.timeout_s,
            ),
            settings.embedding.token.get_secret_value(),
        )
        app.state.store, app.state.embedder = store, client
        checks["vector_store"] = store.reachable
        _log.info("gateway_started", api_clients=len(keys))
        try:
            yield
        finally:
            checks.clear()
            await client.close()
            await store.close()
            provider.shutdown()
            _log.info("gateway_stopped")

    app = FastAPI(
        title="SafeStream AI API",
        version=settings.service.service_version,
        lifespan=lifespan,
        docs_url=None,
        redoc_url=None,
    )
    app.include_router(build_health_router(checks))

    @app.get("/status", tags=["status"])
    async def status_view(request: Request) -> dict[str, Any]:
        state = request.app.state
        if not hasattr(state, "store"):
            return {"phase": "starting"}
        return {
            "phase": "serving",
            "search": {
                "collection": await state.store.ping(),
                "embedding_service": await state.embedder.ready(),
            },
            "api_clients": len(keys),
        }

    api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)

    def require(scope: Scope) -> Any:
        def dependency(
            key: Annotated[str | None, Security(api_key_header)],
        ) -> ApiClient:
            client = keys.authenticate(key)
            if client is None:
                raise HTTPException(
                    status.HTTP_401_UNAUTHORIZED,
                    "missing or invalid API key",
                    headers={"WWW-Authenticate": "ApiKey"},
                )
            if scope not in client.scopes and "admin" not in client.scopes:
                raise HTTPException(
                    status.HTTP_403_FORBIDDEN,
                    f"API key lacks the `{scope}` scope",
                )
            return client

        return Depends(dependency)

    @app.get("/v1/search", response_model=SearchResponse, tags=["search"])
    async def search(
        request: Request,
        q: Annotated[
            str, Query(min_length=1, max_length=g.search_max_query_chars)
        ],
        client: Annotated[ApiClient, require("read")],
        limit: Annotated[
            int, Query(ge=1, le=g.search_max_limit)
        ] = g.search_default_limit,
        decision: Annotated[StoredDecision | None, Query()] = None,
        source: Annotated[
            str | None, Query(min_length=1, max_length=64)
        ] = None,
        min_similarity: Annotated[float | None, Query(ge=-1.0, le=1.0)] = None,
    ) -> SearchResponse:
        query = q.strip()
        if not query:
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_CONTENT, "empty query"
            )
        started = time.perf_counter()
        tracer: trace.Tracer = request.app.state.tracer
        with tracer.start_as_current_span(
            "search",
            attributes={
                "safestream.api_client": client.name,
                "safestream.search.limit": limit,
            },
        ) as span:
            try:
                embedding = await request.app.state.embedder.embed(query)
            except EmbeddingUnavailable as exc:
                _log.warning("search_embedding_unavailable", error=str(exc))
                raise HTTPException(
                    status.HTTP_503_SERVICE_UNAVAILABLE,
                    "embedding service unavailable",
                ) from exc
            try:
                hits = await request.app.state.store.search(
                    embedding.vector,
                    model_version=embedding.model.version,
                    limit=limit,
                    decision=decision,
                    source=source,
                    min_similarity=min_similarity,
                )
            except Exception as exc:
                _log.warning("search_vector_store_failed", exc_info=True)
                raise HTTPException(
                    status.HTTP_503_SERVICE_UNAVAILABLE,
                    "vector store unavailable",
                ) from exc
            span.set_attribute("safestream.search.results", len(hits))
        took_ms = round((time.perf_counter() - started) * 1000, 2)
        # The query text is user content: log its size, not its words.
        _log.info(
            "search",
            api_client=client.name,
            query_chars=len(query),
            results=len(hits),
            took_ms=took_ms,
        )
        return SearchResponse(
            query=query,
            model=embedding.model,
            took_ms=took_ms,
            results=[_result(h) for h in hits],
        )

    return app
