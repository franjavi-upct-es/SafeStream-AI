# services/nlp-worker/nlp_worker/app.py
"""Assemble the nlp-worker: settings -> runtime -> FastAPI probes.

GET /healthz   liveness
GET /readyz    model loaded, consumer polling, results topic, database
GET /status    consumer and inference counters, model identity, p95
POST /v1/explain  internal: per-word highlighting of one text (bearer token),
                  for the api-gateway's triage view (ADR-0019)
"""

import asyncio
from collections.abc import Awaitable, Callable
from typing import Annotated

from fastapi import FastAPI, HTTPException, status
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.trace import Tracer
from pydantic import BaseModel, ConfigDict, Field

from nlp_worker.config import AppSettings
from nlp_worker.model import load_classifier, text_predict
from safestream_common.consumer import ConsumerBackend
from safestream_common.inference import Predict, ResultRepository
from safestream_common.internal_auth import bearer_token_guard
from safestream_common.kafka import ProducerBackend
from safestream_common.schemas import ModelRef
from safestream_common.worker_app import (
    WorkerRuntime,
    create_worker_app,
    inference_runtime,
)
from safestream_db.mlops import model_registration
from safestream_db.results import PostgresResultRepository, create_engine
from safestream_ml.config import ModelSpec, load_models_config
from safestream_ml.inference.nlp_predictor import TextClassifier


class ExplainRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    text: Annotated[str, Field(min_length=1)]
    category: (
        Annotated[str, Field(pattern=r"^[a-z][a-z0-9_]{0,63}$")] | None
    ) = None


class Span(BaseModel):
    start: int
    end: int
    weight: float


class ExplainResponse(BaseModel):
    model: ModelRef
    category: str
    score: float
    spans: list[Span]
    truncated: bool


def create_app(
    settings: AppSettings,
    *,
    producer_backend: ProducerBackend | None = None,
    consumer_backend: ConsumerBackend | None = None,
    repository: ResultRepository | None = None,
    repository_ping: Callable[[], Awaitable[bool]] | None = None,
    load: Callable[[ModelSpec], Awaitable[TextClassifier]] = load_classifier,
    tracer_provider: TracerProvider | None = None,
    exit_on_crash: bool = False,
) -> FastAPI:
    """Production passes only settings; tests inject the I/O edges."""
    spec = load_models_config(settings.worker.models_config_path).require("nlp")
    model = ModelRef(name=spec.name, version=spec.model_version)
    w = settings.worker
    loaded: dict[str, TextClassifier] = {}
    # One explanation at a time: each is dozens of forward passes and shares
    # the CPU with the pipeline.
    explaining = asyncio.Semaphore(1)

    async def setup(tracer: Tracer) -> WorkerRuntime:
        if settings.worker.torch_threads:
            import torch

            torch.set_num_threads(settings.worker.torch_threads)

        engine = None
        repo = repository
        ping = repository_ping
        if repo is None:
            engine = create_engine(settings.database)
            postgres = PostgresResultRepository(engine)
            repo, ping = postgres, postgres.ping
        assert ping is not None

        async def close_engine() -> None:
            if engine is not None:
                await engine.dispose()

        register = model_registration(engine, "nlp", spec)

        async def load_model() -> Predict:
            classifier = await load(spec)
            loaded["classifier"] = classifier
            return text_predict(classifier)

        return await inference_runtime(
            service_name=settings.service.service_name,
            worker="nlp",
            accepts="text",
            model=model,
            load=load_model,
            repository=repo,
            kafka=settings.kafka,
            consumer_settings=settings.consumer,
            topics=settings.topics,
            results_topic=settings.topics.nlp_results,
            tracer=tracer,
            checks={"database": ping},
            on_close=close_engine,
            producer_backend=producer_backend,
            consumer_backend=consumer_backend,
            register=register,
        )

    app = create_worker_app(
        settings.service,
        setup,
        tracer_provider=tracer_provider,
        exit_on_crash=exit_on_crash,
    )

    @app.post(
        "/v1/explain",
        response_model=ExplainResponse,
        tags=["internal"],
        dependencies=[bearer_token_guard(w.explain_token)],
    )
    async def explain(body: ExplainRequest) -> ExplainResponse:
        classifier = loaded.get("classifier")
        if classifier is None:
            raise HTTPException(
                status.HTTP_503_SERVICE_UNAVAILABLE, "model loading"
            )
        if len(body.text) > w.explain_max_chars:
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_CONTENT,
                f"texts are limited to {w.explain_max_chars} characters",
            )
        if (
            body.category is not None
            and body.category not in classifier.categories
        ):
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_CONTENT,
                f"unknown category {body.category!r}",
            )
        try:
            await asyncio.wait_for(
                explaining.acquire(), timeout=w.explain_timeout_s
            )
        except TimeoutError as exc:
            raise HTTPException(
                status.HTTP_503_SERVICE_UNAVAILABLE,
                "busy explaining another item; retry",
                headers={"Retry-After": "2"},
            ) from exc
        try:
            result = await asyncio.to_thread(
                classifier.explain,
                body.text,
                category=body.category,
                max_words=w.explain_max_words,
            )
        finally:
            explaining.release()
        return ExplainResponse(
            model=model,
            category=result.category,
            score=result.score,
            spans=[
                Span(start=s.start, end=s.end, weight=s.weight)
                for s in result.spans
            ],
            truncated=result.truncated,
        )

    return app
