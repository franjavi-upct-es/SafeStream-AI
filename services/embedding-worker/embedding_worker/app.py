# services/embedding-worker/embedding_worker/app.py
"""Assemble the embedding-worker: settings -> runtime -> FastAPI.

    GET  /healthz    liveness
    GET  /readyz     model, both consumers, results topic, database, Qdrant
    GET  /status     counters, model identity, collection
    POST /v1/embed   internal: texts -> vectors (bearer token), for the
                     api-gateway's semantic search, so query and index use
                     the same model

Two consumers share one producer: `content.raw` (embed, find neighbours,
upsert, publish `content.embedding.results`) and `content.decisions` +
`content.audit` (copy each verdict, then each human review, onto its Qdrant
point, so neighbours carry the verdict in force). The worker never publishes
decisions (rule 4); it only reads them.

A background loop deletes old points that are not sanctioned (ADR-0023).
"""

import asyncio
import dataclasses
from collections.abc import Awaitable, Callable, Mapping
from datetime import timedelta
from typing import Annotated, Any

from fastapi import FastAPI, HTTPException, status
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.trace import Tracer
from pydantic import BaseModel, ConfigDict, Field
from qdrant_client.http.exceptions import ResponseHandlingException

from embedding_worker.config import AppSettings
from embedding_worker.model import (
    DecisionLookup,
    ReviewLookup,
    embedding_predict,
)
from safestream_common import metrics
from safestream_common.consumer import (
    ConsumerBackend,
    ContractConsumer,
    Record,
    create_kafka_consumer,
)
from safestream_common.inference import Predict, ResultRepository
from safestream_common.internal_auth import bearer_token_guard
from safestream_common.kafka import ContractProducer, ProducerBackend
from safestream_common.logging import get_logger
from safestream_common.retry import retry_async
from safestream_common.schemas import (
    AuditEvent,
    Contract,
    Decision,
    ModelRef,
    utcnow,
)
from safestream_common.worker_app import (
    CONNECT_POLICY,
    WorkerRuntime,
    create_worker_app,
    every,
    inference_runtime,
    start_consumer,
)
from safestream_db.audit import ReviewOutcomes
from safestream_db.decisions import DecisionRepository
from safestream_db.mlops import model_registration
from safestream_db.results import PostgresResultRepository, create_engine
from safestream_ml.config import ModelSpec, load_models_config
from safestream_ml.inference.embedding_predictor import TextEmbedder
from safestream_vectors.store import (
    CollectionMismatch,
    VectorStore,
    create_client,
)

_log = get_logger(__name__)


class EmbedRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    texts: list[Annotated[str, Field(min_length=1)]] = Field(min_length=1)


class EmbedResponse(BaseModel):
    model: ModelRef
    dimension: int
    vectors: list[list[float]]


async def load_embedder(spec: ModelSpec) -> TextEmbedder:
    embedder = await asyncio.to_thread(TextEmbedder.load, spec)
    await asyncio.to_thread(embedder.warm_up)
    return embedder


def create_app(
    settings: AppSettings,
    *,
    producer_backend: ProducerBackend | None = None,
    consumer_backend: ConsumerBackend | None = None,
    decisions_consumer_backend: ConsumerBackend | None = None,
    repository: ResultRepository | None = None,
    repository_ping: Callable[[], Awaitable[bool]] | None = None,
    decision_lookup: DecisionLookup | None = None,
    review_lookup: ReviewLookup | None = None,
    vector_store: VectorStore | None = None,
    load: Callable[[ModelSpec], Awaitable[TextEmbedder]] = load_embedder,
    tracer_provider: TracerProvider | None = None,
    exit_on_crash: bool = False,
) -> FastAPI:
    """Production passes only settings; tests inject the I/O edges."""
    spec = load_models_config(settings.worker.models_config_path).require(
        "embedding"
    )
    model = ModelRef(name=spec.name, version=spec.model_version)
    w = settings.worker
    loaded: dict[str, TextEmbedder] = {}

    async def setup(tracer: Tracer) -> WorkerRuntime:
        if w.torch_threads:
            import torch

            torch.set_num_threads(w.torch_threads)

        engine = None
        repo, ping, lookup = repository, repository_ping, decision_lookup
        outcomes = review_lookup
        if repo is None or lookup is None:
            engine = create_engine(settings.database)
            postgres = PostgresResultRepository(engine)
            repo = repo or postgres
            ping = ping or postgres.ping
            lookup = lookup or DecisionRepository(engine)
            outcomes = outcomes or ReviewOutcomes(engine)
        assert ping is not None and lookup is not None and outcomes is not None
        reviews: ReviewLookup = outcomes
        decisions: DecisionLookup = lookup
        store = vector_store or VectorStore(
            create_client(settings.qdrant), settings.qdrant.collection
        )

        async def close() -> None:
            await store.close()
            if engine is not None:
                await engine.dispose()

        async def load_model() -> Predict:
            embedder = await load(spec)
            await retry_async(
                "qdrant collection",
                lambda: store.ensure_collection(embedder.dimension),
                policy=CONNECT_POLICY,
                retry_on=(OSError, ResponseHandlingException),
                give_up_on=(CollectionMismatch,),
            )
            loaded["embedder"] = embedder
            return embedding_predict(
                embedder,
                store,
                decisions,
                reviews,
                model_version=model.version,
                neighbours_limit=w.neighbours_limit,
                min_similarity=w.neighbour_min_similarity,
            )

        async def follow_decisions(
            producer: ContractProducer,
        ) -> Mapping[str, ContractConsumer[Any]]:
            async def on_verdict(
                event: Decision | AuditEvent, record: Record
            ) -> None:
                if isinstance(event, AuditEvent):
                    await store.apply_review(event)
                else:
                    await store.set_decision(event)
                    # Topics have no order between them: after a pause, the
                    # review of this verdict may have come first and found
                    # nothing to change.
                    for review in await reviews.of(event.event_id):
                        await store.apply_outcome(
                            content_id=event.content_id,
                            decision_event_id=event.event_id,
                            action=review.action,
                            final_decision=review.final_decision,
                        )

            topics = settings.topics
            inputs: dict[str, type[Contract]] = {
                topics.decisions: Decision,
                topics.audit: AuditEvent,
            }
            follower_settings = settings.consumer.model_copy(
                update={
                    "group_id": f"{settings.consumer.group_id}.decisions",
                    # One at a time: cheap work, and the two topics concern
                    # the same points.
                    "concurrency": 1,
                }
            )
            follower = await start_consumer(
                decisions_consumer_backend
                or create_kafka_consumer(
                    settings.kafka,
                    follower_settings,
                    list(inputs),
                ),
                model=inputs,
                handler=on_verdict,
                producer=producer,
                topics=settings.topics,
                service_name=settings.service.service_name,
                settings=follower_settings,
                tracer=tracer,
            )
            return {"decisions": follower}

        runtime = await inference_runtime(
            service_name=settings.service.service_name,
            worker="embedding",
            accepts="text",
            model=model,
            load=load_model,
            repository=repo,
            kafka=settings.kafka,
            consumer_settings=settings.consumer,
            topics=settings.topics,
            results_topic=settings.topics.embedding_results,
            tracer=tracer,
            checks={"database": ping, "vector_store": store.ping},
            on_close=close,
            producer_backend=producer_backend,
            consumer_backend=consumer_backend,
            extra_consumers=follow_decisions,
            register=model_registration(engine, "embedding", spec),
        )
        failures: dict[str, int] = {}
        retention: dict[str, Any] = {}

        async def expire() -> None:
            now = utcnow()
            deleted = await store.expire(now - timedelta(days=w.retention_days))
            retention.update(at=now.isoformat(), embeddings_deleted=deleted)
            metrics.purged("embeddings", deleted)
            _log.info("embedding_retention_applied", **retention)

        base_status = runtime.status
        return dataclasses.replace(
            runtime,
            background=[
                *runtime.background,
                every(w.retention_interval_s, "retention", expire, failures),
            ],
            status=lambda: {
                **base_status(),
                "retention": dict(retention) or None,
                "job_failures": dict(failures),
                "vector_store": {
                    "collection": store.collection,
                    "dimension": (
                        loaded["embedder"].dimension
                        if "embedder" in loaded
                        else None
                    ),
                },
            },
        )

    app = create_worker_app(
        settings.service,
        setup,
        tracer_provider=tracer_provider,
        exit_on_crash=exit_on_crash,
    )

    @app.post(
        "/v1/embed",
        response_model=EmbedResponse,
        tags=["internal"],
        dependencies=[bearer_token_guard(w.embed_token)],
    )
    async def embed(body: EmbedRequest) -> EmbedResponse:
        embedder = loaded.get("embedder")
        if embedder is None:
            raise HTTPException(
                status.HTTP_503_SERVICE_UNAVAILABLE, "model loading"
            )
        if len(body.texts) > w.embed_max_texts:
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_CONTENT,
                f"at most {w.embed_max_texts} texts per request",
            )
        if any(len(t) > w.embed_max_chars for t in body.texts):
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_CONTENT,
                f"texts are limited to {w.embed_max_chars} characters",
            )
        vectors = await asyncio.to_thread(embedder.embed, body.texts)
        return EmbedResponse(
            model=model, dimension=embedder.dimension, vectors=vectors
        )

    return app
