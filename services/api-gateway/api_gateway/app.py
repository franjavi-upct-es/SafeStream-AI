# services/api-gateway/api_gateway/app.py
"""The public API of SafeStream AI (ADR-0016, ADR-0017).

    GET  /healthz /readyz /status          probes (readiness: database, Kafka)
    GET  /v1/me                            who am I (any key)
    POST /v1/ingest                        text into content.raw       (ingest)
    POST /v1/ingest/image                  image into raw-media        (ingest)
    GET  /v1/decisions/{content_id}        latest decision + review    (read)
    GET  /v1/queue                         triage queue, keyset pages  (read)
    GET  /v1/explanations/{decision_id}    word highlighting           (read)
    GET  /v1/media/{decision_id}           the image behind a decision (read)
    GET  /v1/search?q=                     semantic search             (read)
    GET  /v1/metrics/summary               MLOps summary               (read)
    POST /v1/reviews                       confirm/overturn/escalate   (audit)
    GET  /v1/reviews?decision_event_id=    review history              (audit)
    WS   /ws/stream                        live decisions and reviews  (read)

Every authenticated call counts against the client's per-minute limit in
Redis; responses carry `X-RateLimit-*` headers and a 429 has `Retry-After`.
"""

import asyncio
import contextlib
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Annotated, Any
from uuid import UUID, uuid4

from fastapi import (
    Depends,
    FastAPI,
    File,
    Form,
    HTTPException,
    Query,
    Request,
    Response,
    Security,
    UploadFile,
    WebSocket,
    status,
)
from fastapi.security import APIKeyHeader
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.trace import SpanKind, Status, StatusCode
from starlette.types import ASGIApp, Receive, Send
from starlette.types import Scope as AsgiScope

from api_gateway import ratelimit
from api_gateway.auth import Authenticator, Principal, Scope
from api_gateway.config import AppSettings
from api_gateway.embedding_client import EmbeddingUnavailable
from api_gateway.explain_client import ExplainUnavailable
from api_gateway.media import (
    MediaNotFound,
    MediaUnavailable,
    sniff_image,
    upload_key,
)
from api_gateway.models import (
    Accepted,
    DecisionOut,
    ExplanationOut,
    IngestText,
    Me,
    QueuePage,
    ReviewCreated,
    ReviewIn,
    ReviewOut,
    SearchResponse,
    decision_out,
    review_out,
    search_result,
)
from api_gateway.reviews import check_review
from api_gateway.services import Services, build_services
from api_gateway.stream import Hub, StreamPolicy, serve
from safestream_common.fanout import DECISIONS, REVIEWS, review_message
from safestream_common.health import ReadinessCheck, build_health_router
from safestream_common.logging import configure_logging, get_logger
from safestream_common.schemas import (
    AuditEvent,
    ContentEvent,
    ModelRef,
    Reviewer,
    utcnow,
)
from safestream_common.tracing import configure_tracing
from safestream_db.audit import (
    REVIEW_STATES,
    QueueFilter,
    ReviewConflict,
    UnknownDecision,
    decode_cursor,
    encode_cursor,
)

_log = get_logger(__name__)
ServicesFactory = Callable[[AppSettings, Any], Awaitable[Services]]


class TracingMiddleware:
    """One server span per HTTP request: method, route template, status."""

    def __init__(self, app: ASGIApp, tracer_name: str) -> None:
        self._app = app
        self._tracer_name = tracer_name

    async def __call__(
        self,
        scope: AsgiScope,
        receive: Receive,
        send: Send,
    ) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        tracer = trace.get_tracer(self._tracer_name)
        status_code = 500

        async def capture(message: Any) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = message["status"]
            await send(message)

        with tracer.start_as_current_span(
            f"{scope['method']} {scope['path']}", kind=SpanKind.SERVER
        ) as span:
            try:
                await self._app(scope, receive, capture)
            finally:
                route = scope.get("route")
                template = getattr(route, "path", scope["path"])
                span.update_name(f"{scope['method']} {template}")
                span.set_attribute("http.request.method", scope["method"])
                span.set_attribute("http.route", template)
                span.set_attribute("http.response.status_code", status_code)
                if status_code >= 500:
                    span.set_status(Status(StatusCode.ERROR))


def create_app(
    settings: AppSettings,
    *,
    services_factory: ServicesFactory = build_services,
    tracer_provider: TracerProvider | None = None,
) -> FastAPI:
    """Production passes only settings; tests pass in-memory services."""
    g = settings.gateway
    topics = settings.topics
    checks: dict[str, ReadinessCheck] = {}
    decisions_channel = settings.redis.channel(DECISIONS)
    reviews_channel = settings.redis.channel(REVIEWS)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        service = settings.service
        configure_logging(service.service_name, service.log_level)
        provider = tracer_provider or configure_tracing(service)
        tracer = provider.get_tracer(service.service_name)
        services = await services_factory(settings, tracer)
        hub = Hub(
            services.broker,
            [decisions_channel, reviews_channel],
            queue_size=g.ws_queue_size,
        )
        stop = asyncio.Event()
        hub_task = asyncio.create_task(hub.run(stop))
        app.state.services = services
        app.state.hub = hub
        app.state.authenticator = Authenticator(
            services.clients, ttl_s=g.auth_cache_ttl_s
        )

        async def kafka_ready() -> bool:
            return await services.producer.topic_ready(topics.raw)

        checks["database"] = services.database_ping
        checks["kafka"] = kafka_ready
        _log.info("gateway_started")
        try:
            yield
        finally:
            checks.clear()
            stop.set()
            hub_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await hub_task
            await services.close()
            provider.shutdown()
            _log.info("gateway_stopped")

    app = FastAPI(
        title="SafeStream AI API",
        version=settings.service.service_version,
        lifespan=lifespan,
        docs_url=None,
        redoc_url=None,
    )
    app.add_middleware(
        TracingMiddleware, tracer_name=settings.service.service_name
    )
    app.include_router(build_health_router(checks))
    api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)

    def svc(request: Request) -> Services:
        services: Services = request.app.state.services
        return services

    async def admit(
        request: Request, principal: Principal
    ) -> ratelimit.Verdict:
        verdict = await svc(request).limiter.hit(
            str(principal.id), principal.rate_limit_per_minute
        )
        if verdict.degraded and not verdict.allowed:
            raise HTTPException(
                status.HTTP_503_SERVICE_UNAVAILABLE, "rate limiter unavailable"
            )
        if not verdict.allowed:
            raise HTTPException(
                status.HTTP_429_TOO_MANY_REQUESTS,
                "rate limit exceeded",
                headers=ratelimit.headers(verdict),
            )
        return verdict

    def require(scope: Scope | None) -> Any:
        async def dependency(
            request: Request,
            response: Response,
            key: Annotated[str | None, Security(api_key_header)],
        ) -> Principal:
            authenticator: Authenticator = request.app.state.authenticator
            principal = await authenticator.authenticate(key)
            if principal is None:
                raise HTTPException(
                    status.HTTP_401_UNAUTHORIZED,
                    "missing or invalid API key",
                    headers={"WWW-Authenticate": "ApiKey"},
                )
            if scope is not None and not principal.allows(scope):
                raise HTTPException(
                    status.HTTP_403_FORBIDDEN,
                    f"API key lacks the `{scope}` scope",
                )
            verdict = await admit(request, principal)
            response.headers.update(ratelimit.headers(verdict))
            return principal

        return Depends(dependency)

    Reader = Annotated[Principal, require("read")]
    Ingestor = Annotated[Principal, require("ingest")]
    Auditor = Annotated[Principal, require("audit")]
    Anyone = Annotated[Principal, require(None)]

    @app.get("/status", tags=["status"])
    async def status_view(request: Request) -> dict[str, Any]:
        state = request.app.state
        if not hasattr(state, "services"):
            return {"phase": "starting"}
        services: Services = state.services
        return {
            "phase": "serving",
            "stream": {
                "connections": state.hub.connections,
                "subscribed": state.hub.subscribed.is_set(),
                **state.hub.stats.as_dict(),
            },
            "rate_limiter": {"degraded": services.limiter.degraded_count},
            "dependencies": {
                "redis": await services.broker.ping(),
                "search_collection": await services.store.ping(),
                "embedding_service": await services.embedder.ready(),
            },
        }

    # -- identity -------------------------------------------------------------

    @app.get("/v1/me", response_model=Me, tags=["identity"])
    async def me(principal: Anyone) -> Me:
        return Me(
            id=principal.id,
            name=principal.name,
            scopes=sorted(principal.scopes),
            role=principal.role,
            rate_limit_per_minute=principal.rate_limit_per_minute,
        )

    # -- ingestion ------------------------------------------------------------

    async def publish_content(
        request: Request,
        event: ContentEvent,
    ) -> Accepted:
        try:
            await svc(request).producer.publish(topics.raw, event)
        except Exception as exc:
            _log.warning("ingest_publish_failed", exc_info=True)
            raise HTTPException(
                status.HTTP_503_SERVICE_UNAVAILABLE,
                "could not enqueue the content",
            ) from exc
        return Accepted(
            content_id=event.content_id,
            idempotency_key=event.idempotency_key,
            event_id=event.event_id,
            status_url=f"/v1/decisions/{event.content_id}",
        )

    @app.post(
        "/v1/ingest",
        response_model=Accepted,
        status_code=status.HTTP_202_ACCEPTED,
        tags=["ingestion"],
    )
    async def ingest(
        request: Request, body: IngestText, principal: Ingestor
    ) -> Accepted:
        if len(body.text) > g.ingest_max_text_chars:
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_CONTENT,
                f"texts are limited to {g.ingest_max_text_chars} characters",
            )
        event = ContentEvent.new_text(
            body.text,
            source="api",
            content_id=body.content_id,
            content_version=body.content_version,
            metadata={**(body.metadata or {}), "api_client": principal.name},
        )
        return await publish_content(request, event)

    @app.post(
        "/v1/ingest/image",
        response_model=Accepted,
        status_code=status.HTTP_202_ACCEPTED,
        tags=["ingestion"],
    )
    async def ingest_image(
        request: Request,
        principal: Ingestor,
        file: Annotated[UploadFile, File()],
        content_id: Annotated[UUID | None, Form()] = None,
        content_version: Annotated[int, Form(ge=1)] = 1,
    ) -> Accepted:
        data = await file.read(g.ingest_max_image_bytes + 1)
        if len(data) > g.ingest_max_image_bytes:
            raise HTTPException(
                status.HTTP_413_CONTENT_TOO_LARGE,
                f"images are limited to {g.ingest_max_image_bytes} bytes",
            )
        sniffed = sniff_image(data)
        if sniffed is None:
            raise HTTPException(
                status.HTTP_415_UNSUPPORTED_MEDIA_TYPE,
                "only PNG, JPEG, GIF and WebP images are accepted",
            )
        mime, extension = sniffed
        cid = content_id or uuid4()
        try:
            ref = await svc(request).media.put(
                upload_key(cid, content_version, extension),
                data,
                content_type=mime,
            )
        except MediaUnavailable as exc:
            raise HTTPException(
                status.HTTP_503_SERVICE_UNAVAILABLE,
                "object storage unavailable",
            ) from exc
        event = ContentEvent.new_image(
            ref,
            source="api",
            content_id=cid,
            content_version=content_version,
            metadata={"api_client": principal.name, "bytes": len(data)},
        )
        return await publish_content(request, event)

    # -- decisions and the triage queue ---------------------------------------

    @app.get(
        "/v1/decisions/{content_id}",
        response_model=DecisionOut,
        tags=["decisions"],
    )
    async def decision(
        request: Request, content_id: UUID, principal: Reader
    ) -> DecisionOut:
        view = await svc(request).views.latest_for_content(content_id)
        if view is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "no decision yet")
        return decision_out(view)

    @app.get("/v1/queue", response_model=QueuePage, tags=["decisions"])
    async def queue(
        request: Request,
        principal: Reader,
        state: Annotated[list[str] | None, Query()] = None,
        decision: Annotated[list[str] | None, Query()] = None,
        content_type: Annotated[
            str | None, Query(pattern="^(text|image)$")
        ] = None,
        order: Annotated[str, Query(pattern="^(oldest|newest)$")] = "oldest",
        limit: Annotated[int, Query(ge=1, le=g.queue_max_limit)] = 50,
        cursor: Annotated[str | None, Query(max_length=200)] = None,
    ) -> QueuePage:
        states = _split(state) or ["unreviewed", "escalated"]
        verdicts = _split(decision) or ["review_required"]
        if not set(states) <= set(REVIEW_STATES):
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_CONTENT,
                f"state must be among {list(REVIEW_STATES)}",
            )
        if not set(verdicts) <= {"allow", "review_required", "block"}:
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_CONTENT, "unknown decision"
            )
        try:
            after = decode_cursor(cursor) if cursor else None
        except ValueError as exc:
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_CONTENT, "bad cursor"
            ) from exc
        page = await svc(request).views.queue(
            QueueFilter(
                decisions=verdicts,
                states=states,  # type: ignore[arg-type]
                content_type=content_type,
                oldest_first=order == "oldest",
                limit=limit,
                after=after,
            )
        )
        return QueuePage(
            items=[decision_out(v) for v in page.items],
            next_cursor=(
                encode_cursor(page.next_cursor) if page.next_cursor else None
            ),
        )

    async def view_or_404(request: Request, decision_event_id: UUID) -> Any:
        view = await svc(request).views.by_event_id(decision_event_id)
        if view is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "unknown decision")
        return view

    @app.get(
        "/v1/explanations/{decision_event_id}",
        response_model=ExplanationOut,
        tags=["decisions"],
    )
    async def explanation(
        request: Request,
        decision_event_id: UUID,
        principal: Reader,
        category: Annotated[
            str | None, Query(pattern=r"^[a-z][a-z0-9_]{0,63}$")
        ] = None,
    ) -> ExplanationOut:
        view = await view_or_404(request, decision_event_id)
        if view.content_type != "text" or view.text is None:
            raise HTTPException(
                status.HTTP_409_CONFLICT,
                "only stored text content can be explained",
            )
        nlp = [m for m in view.decision.model_versions if m.worker == "nlp"]
        model_version = nlp[0].version if nlp else "unknown"
        try:
            result = await svc(request).explainer.explain(
                view.text,
                category=category or view.decision.category,
                model_version=model_version,
            )
        except ExplainUnavailable as exc:
            raise HTTPException(
                status.HTTP_503_SERVICE_UNAVAILABLE,
                "explanations are unavailable",
            ) from exc
        return ExplanationOut(decision_event_id=decision_event_id, **result)

    @app.get("/v1/media/{decision_event_id}", tags=["decisions"])
    async def media(
        request: Request, decision_event_id: UUID, principal: Reader
    ) -> Response:
        view = await view_or_404(request, decision_event_id)
        if view.media_ref is None:
            raise HTTPException(
                status.HTTP_404_NOT_FOUND, "no image for this decision"
            )
        try:
            image = await svc(request).media.read(view.media_ref)
        except MediaNotFound as exc:
            raise HTTPException(
                status.HTTP_404_NOT_FOUND, "image not available"
            ) from exc
        except MediaUnavailable as exc:
            raise HTTPException(
                status.HTTP_503_SERVICE_UNAVAILABLE,
                "object storage unavailable",
            ) from exc
        return Response(
            content=image.data,
            media_type=image.content_type,
            headers={
                "Cache-Control": "private, max-age=300",
                "X-Content-Type-Options": "nosniff",
                "Content-Security-Policy": "default-src 'none'; sandbox",
                "Content-Disposition": "inline",
            },
        )

    # -- reviews --------------------------------------------------------------

    @app.post(
        "/v1/reviews",
        response_model=ReviewCreated,
        status_code=status.HTTP_201_CREATED,
        tags=["reviews"],
    )
    async def create_review(
        request: Request,
        response: Response,
        body: ReviewIn,
        principal: Auditor,
    ) -> ReviewCreated:
        services = svc(request)
        view = await view_or_404(request, body.decision_event_id)
        latest = view.review.event_id if view.review is not None else None
        retry = body.review_id is not None and body.review_id == latest
        if not retry:
            if body.expected_review_id != latest:
                raise _conflict(view)
            refusal = check_review(
                role=principal.role,
                state=view.review_state,
                action=body.action,
                final_decision=body.final_decision,
                effective_decision=view.effective_decision,
            )
            if refusal is not None:
                raise HTTPException(refusal.status, refusal.detail)
        assert principal.role is not None  # the audit scope implies a role
        review = AuditEvent(
            event_id=body.review_id or uuid4(),
            content_id=view.decision.content_id,
            decision_event_id=view.decision.event_id,
            action=body.action,
            final_decision=(
                body.final_decision if body.action == "overturn" else None
            ),
            reviewer=Reviewer(id=str(principal.id), role=principal.role),  # type: ignore[arg-type]
            note=body.note,
            occurred_at=utcnow(),
        )

        async def publish() -> None:
            # Inside the review's transaction: no event, no review.
            await services.producer.publish(topics.audit, review)

        try:
            stored, created = await services.reviews.add(
                review,
                previous_review_id=body.expected_review_id,
                before_commit=publish,
            )
        except ReviewConflict as exc:
            fresh = await view_or_404(request, body.decision_event_id)
            raise _conflict(fresh) from exc
        except UnknownDecision as exc:  # pragma: no cover - checked above
            raise HTTPException(
                status.HTTP_404_NOT_FOUND, "unknown decision"
            ) from exc
        except Exception as exc:
            _log.warning("review_store_failed", exc_info=True)
            raise HTTPException(
                status.HTTP_503_SERVICE_UNAVAILABLE,
                "could not record the review",
            ) from exc
        if created:
            try:
                await services.broker.publish(
                    reviews_channel, review_message(stored.event)
                )
            except Exception:
                _log.warning("review_fanout_failed", exc_info=True)
            _log.info(
                "review_recorded",
                decision_event_id=str(review.decision_event_id),
                action=review.action,
                reviewer_role=principal.role,
            )
        else:
            response.status_code = status.HTTP_200_OK
        fresh = await view_or_404(request, body.decision_event_id)
        return ReviewCreated(
            review=review_out(stored), decision=decision_out(fresh)
        )

    @app.get("/v1/reviews", response_model=list[ReviewOut], tags=["reviews"])
    async def review_history(
        request: Request,
        principal: Auditor,
        decision_event_id: Annotated[UUID, Query()],
    ) -> list[ReviewOut]:
        await view_or_404(request, decision_event_id)
        history = await svc(request).reviews.history(decision_event_id)
        return [review_out(r) for r in history]

    # -- search and metrics ---------------------------------------------------

    @app.get("/v1/search", response_model=SearchResponse, tags=["search"])
    async def search(
        request: Request,
        q: Annotated[
            str, Query(min_length=1, max_length=g.search_max_query_chars)
        ],
        principal: Reader,
        limit: Annotated[
            int, Query(ge=1, le=g.search_max_limit)
        ] = g.search_default_limit,
        decision: Annotated[
            str | None,
            Query(pattern="^(allow|review_required|block|pending)$"),
        ] = None,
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
        services = svc(request)
        started = time.perf_counter()
        try:
            embedding = await services.embedder.embed(query)
        except EmbeddingUnavailable as exc:
            raise HTTPException(
                status.HTTP_503_SERVICE_UNAVAILABLE,
                "embedding service unavailable",
            ) from exc
        try:
            hits = await services.store.search(
                embedding.vector,
                model_version=embedding.model.version,
                limit=limit,
                decision=decision,  # type: ignore[arg-type]
                source=source,
                min_similarity=min_similarity,
            )
        except Exception as exc:
            _log.warning("search_vector_store_failed", exc_info=True)
            raise HTTPException(
                status.HTTP_503_SERVICE_UNAVAILABLE, "vector store unavailable"
            ) from exc
        took_ms = round((time.perf_counter() - started) * 1000, 2)
        # The query is user content: log its size, never its words.
        _log.info(
            "search",
            api_client=principal.name,
            query_chars=len(query),
            results=len(hits),
            took_ms=took_ms,
        )
        return SearchResponse(
            query=query,
            model=ModelRef(
                name=embedding.model.name, version=embedding.model.version
            ),
            took_ms=took_ms,
            results=[search_result(h) for h in hits],
        )

    @app.get("/v1/metrics/summary", tags=["metrics"])
    async def metrics_summary(
        request: Request,
        principal: Reader,
        window_minutes: Annotated[int, Query(ge=1, le=7 * 24 * 60)] = 60,
    ) -> dict[str, Any]:
        return await svc(request).metrics(window_minutes)

    # -- live stream ----------------------------------------------------------

    stream_policy = StreamPolicy(
        allowed_origins=g.allowed_origins,
        auth_timeout_s=g.ws_auth_timeout_s,
        heartbeat_s=g.ws_heartbeat_s,
        max_connections_per_client=g.ws_max_connections_per_client,
    )

    @app.websocket("/ws/stream")
    async def stream(ws: WebSocket) -> None:
        state = ws.app.state

        async def admit_ws(principal: Principal) -> bool:
            verdict = await state.services.limiter.hit(
                str(principal.id),
                principal.rate_limit_per_minute,
            )
            return bool(verdict.allowed)

        await serve(
            ws,
            hub=state.hub,
            policy=stream_policy,
            authenticate=state.authenticator.authenticate,
            admit=admit_ws,
        )

    return app


def _split(values: list[str] | None) -> list[str]:
    """`?state=a,b&state=c` -> [a, b, c]."""
    return [v for raw in values or [] for v in raw.split(",") if v]


def _conflict(view: Any) -> HTTPException:
    return HTTPException(
        status.HTTP_409_CONFLICT,
        {
            "message": "the decision changed since you loaded it; "
            "review it again",
            "decision": decision_out(view).model_dump(mode="json"),
        },
    )
