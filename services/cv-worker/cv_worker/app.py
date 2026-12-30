# services/cv-worker/cv_worker/app.py
"""Assemble the cv-worker: settings -> runtime -> FastAPI probes.

GET /healthz   liveness
GET /readyz    model, consumer, results topic, database, raw-media bucket
GET /status    consumer and inference counters, model identity, p95
"""

from collections.abc import Awaitable, Callable

from fastapi import FastAPI
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.trace import Tracer

from cv_worker.config import AppSettings
from cv_worker.media import MediaReader, S3MediaReader
from cv_worker.model import load_image_predict
from safestream_common.consumer import ConsumerBackend
from safestream_common.inference import Predict, ResultRepository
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

Loader = Callable[[ModelSpec, MediaReader], Awaitable[Predict]]


def create_app(
    settings: AppSettings,
    *,
    producer_backend: ProducerBackend | None = None,
    consumer_backend: ConsumerBackend | None = None,
    repository: ResultRepository | None = None,
    repository_ping: Callable[[], Awaitable[bool]] | None = None,
    media: MediaReader | None = None,
    load: Loader | None = None,
    tracer_provider: TracerProvider | None = None,
    exit_on_crash: bool = False,
) -> FastAPI:
    """Production passes only settings; tests inject the I/O edges."""
    spec = load_models_config(settings.worker.models_config_path).require("cv")
    max_pixels = settings.worker.max_pixels

    async def default_load(
        model_spec: ModelSpec, reader: MediaReader
    ) -> Predict:
        return await load_image_predict(
            model_spec, reader, max_pixels=max_pixels
        )

    loader = load or default_load

    async def setup(tracer: Tracer) -> WorkerRuntime:
        if settings.worker.torch_threads:
            import torch

            torch.set_num_threads(settings.worker.torch_threads)

        reader = media or S3MediaReader.from_settings(
            settings.storage, max_bytes=settings.worker.max_media_bytes
        )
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

        async def load_model() -> Predict:
            return await loader(spec, reader)

        return await inference_runtime(
            service_name=settings.service.service_name,
            worker="cv",
            accepts="image",
            model=ModelRef(name=spec.name, version=spec.model_version),
            load=load_model,
            repository=repo,
            kafka=settings.kafka,
            consumer_settings=settings.consumer,
            topics=settings.topics,
            results_topic=settings.topics.cv_results,
            tracer=tracer,
            checks={"database": ping, "object_storage": reader.ready},
            on_close=close_engine,
            producer_backend=producer_backend,
            consumer_backend=consumer_backend,
            register=model_registration(engine, "cv", spec),
        )

    return create_worker_app(
        settings.service,
        setup,
        tracer_provider=tracer_provider,
        exit_on_crash=exit_on_crash,
    )
