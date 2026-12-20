# services/embedding-worker/embedding_worker/app.py
"""Assemble the embedding-worker: settings -> runtime -> FastAPI.

    GET  /healthz    liveness
    GET  /readyz     model, both consumers, results topic, database, Qdrant
    GET  /status     counters, model identity, collection
    POST /v1/embed   internal: texts -> vectors (bearer token), for the
                     api-gateway's semantic search, so query and index use
                     the same model

Two consumers share one producer: `content.raw` (embed, find neighbours,
upsert, publish `content.embedding.results`) and `content.decisions`
(copy each verdict onto its Qdrant point). The worker never publishes
decisions (rule 4); it only reads them.
"""

import asyncio
import dataclasses
import hmac
from collections.abc import Awaitable, Callable, Mapping
from typing import Annotated, Any

from fastapi import Depends, FastAPI, HTTPException, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.trace import Tracer
from pydantic import BaseModel, ConfigDict, Field
from qdrant_client.http.exceptions import ResponseHandlingException

from embedding_worker.config import AppSettings
from embedding_worker.model import DecisionLookup, embedding_predict
from safestream_common.consumer import (
    ConsumerBackend,
    ContractConsumer,
    Record,
    create_kafka_consumer,
)
from safestream_common.inference import Predict, ResultRepository
from safestream_common.kafka import ContractProducer, ProducerBackend
from safestream_common.logging import get_logger
from safestream_common.retry import retry_async
from safestream_common.schemas import Decision, ModelRef
from safestream_common.worker_app import (
    CONNECT_POLICY,
    WorkerRuntime,
    create_worker_app,
    inference_runtime,
    start_consumer,
)
from safestream_db.decisions import DecisionRepository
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
        if repo is None or lookup is None:
            engine = create_engine(settings.database)
            postgres = PostgresResultRepository(engine)
            repo = repo or postgres
            ping = ping or postgres.ping
            lookup = lookup or DecisionRepository(engine)
        assert ping is not None and lookup is not None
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
                model_version=model.version,
                neighbours_limit=w.neighbours_limit,
                min_similarity=w.neighbour_min_similarity,
            )

        async def follow_decisions(
            producer: ContractProducer,
        ) -> Mapping[str, ContractConsumer[Any]]:
            async def on_decision(decision: Decision, record: Record) -> None:
                await store.set_decision(decision)

            follower_settings = settings.consumer.model_copy(
                update={"group_id": f"{settings.consumer.group_id}.decisions"}
            )
            follower = await start_consumer(
                decisions_consumer_backend
                or create_kafka_consumer(
                    settings.kafka,
                    follower_settings,
                    [settings.topics.decisions],
                ),
                model=Decision,
                handler=on_decision,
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
        )
        base_status = runtime.status
        return dataclasses.replace(
            runtime,
            status=lambda: {
                **base_status(),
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
    bearer = HTTPBearer(auto_error=False)
    expected = w.embed_token.get_secret_value().encode()

    def authorised(
        credentials: Annotated[
            HTTPAuthorizationCredentials | None, Depends(bearer)
        ],
    ) -> None:
        given = (credentials.credentials if credentials else "").encode()
        if not hmac.compare_digest(given, expected):
            raise HTTPException(
                status.HTTP_401_UNAUTHORIZED,
                "invalid or missing bearer token",
                headers={"WWW-Authenticate": "Bearer"},
            )

    @app.post(
        "/v1/embed",
        response_model=EmbedResponse,
        tags=["internal"],
        dependencies=[Depends(authorised)],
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
