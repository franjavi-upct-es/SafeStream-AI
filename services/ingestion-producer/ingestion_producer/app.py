# services/ingestion-producer/ingestion_producer/app.py
"""FastAPI surface and lifecycle for the ingestion producer.

The HTTP server exists for probes and introspection only (rule 9):
  GET /healthz   liveness
  GET /readyz    Kafka topic reachable, raw-media bucket reachable, loop alive
  GET /status    counters of the ingestion loop

The ingestion loop runs as a background task owned by the app lifespan.
"""

# No `from __future__ import annotations`: FastAPI resolves annotations at
# runtime (v1 hardening learning).

import asyncio
import os
import random
import signal
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from aiokafka.errors import KafkaError
from fastapi import FastAPI
from opentelemetry.sdk.trace import TracerProvider

from ingestion_producer.config import AppSettings
from ingestion_producer.media import MediaStore, S3MediaStore
from ingestion_producer.pipeline import IngestionPipeline, Pacer
from ingestion_producer.sources import (
    ImageDirectorySource,
    ImageSource,
    JigsawCsvSource,
    SyntheticImageSource,
    SyntheticTextSource,
    TextSource,
)
from safestream_common.health import ReadinessCheck, build_health_router
from safestream_common.http import NATIVE_TELEMETRY_OFF, TelemetryMiddleware
from safestream_common.kafka import (
    ContractProducer,
    ProducerBackend,
    create_kafka_producer,
)
from safestream_common.logging import get_logger
from safestream_common.retry import RetryPolicy, retry_async
from safestream_common.telemetry import configure_telemetry

_log = get_logger(__name__)

CONNECT_POLICY = RetryPolicy(attempts=10, base_delay_s=0.5, max_delay_s=5.0)


def build_sources(
    settings: AppSettings, rng: random.Random
) -> tuple[TextSource, ImageSource | None]:
    """Instantiate the configured text and image sources."""
    p = settings.producer
    text: TextSource
    if p.text_source == "jigsaw":
        assert p.jigsaw_csv is not None  # enforced by ProducerSettings
        text = JigsawCsvSource(p.jigsaw_csv)
    else:
        text = SyntheticTextSource(rng)

    image: ImageSource | None
    if p.image_source == "synthetic":
        image = SyntheticImageSource(rng)
    elif p.image_source == "directory":
        assert p.image_dir is not None  # enforced by ProducerSettings
        image = ImageDirectorySource(p.image_dir, p.max_image_bytes)
    else:
        image = None
    return text, image


def create_app(
    settings: AppSettings,
    *,
    kafka_backend: ProducerBackend | None = None,
    media_store: MediaStore | None = None,
    tracer_provider: TracerProvider | None = None,
    exit_on_crash: bool = False,
) -> FastAPI:
    """Build the app. Tests inject fakes; production passes only settings."""
    checks: dict[str, ReadinessCheck] = {}
    service_name = settings.service.service_name

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        service = settings.service
        telemetry = configure_telemetry(
            service, tracer_provider=tracer_provider
        )
        tracer = telemetry.tracer_provider.get_tracer("ingestion_producer")

        producer = ContractProducer(
            kafka_backend or create_kafka_producer(settings.kafka),
            tracer=tracer,
        )
        await retry_async(
            "kafka connect",
            producer.start,
            policy=CONNECT_POLICY,
            retry_on=(KafkaError, OSError),
        )
        media = media_store or S3MediaStore.from_settings(settings.storage)

        p = settings.producer
        rng = random.Random(p.seed)
        text_source, image_source = build_sources(settings, rng)
        pipeline = IngestionPipeline(
            producer=producer,
            media=media,
            topics=settings.topics,
            text_source=text_source,
            image_source=image_source,
            image_ratio=p.effective_image_ratio,
            loop=p.loop,
            max_events=p.max_events,
            retry_policy=RetryPolicy(
                attempts=p.retry_attempts,
                base_delay_s=p.retry_base_delay_s,
                max_delay_s=max(p.retry_max_delay_s, p.retry_base_delay_s),
            ),
            rng=rng,
            pacer=Pacer(p.events_per_second),
            tracer=tracer,
        )
        app.state.pipeline = pipeline

        async def pipeline_alive() -> bool:
            return not pipeline.stats.crashed

        checks["kafka"] = lambda: producer.topic_ready(settings.topics.raw)
        checks["object_storage"] = media.ready
        checks["pipeline"] = pipeline_alive

        stop = asyncio.Event()
        task = asyncio.create_task(
            pipeline.run(stop), name="ingestion-pipeline"
        )

        def on_done(done: asyncio.Task[None]) -> None:
            if done.cancelled() or done.exception() is None:
                return
            pipeline.stats.crashed = True
            _log.critical(
                "pipeline_crashed",
                error=repr(done.exception()),
                exc_info=done.exception(),
            )
            if exit_on_crash:
                # Let the orchestrator restart the container.
                os.kill(os.getpid(), signal.SIGTERM)

        task.add_done_callback(on_done)
        _log.info(
            "producer_started",
            text_source=p.text_source,
            image_source=p.image_source,
            image_ratio=p.effective_image_ratio,
            events_per_second=p.events_per_second,
        )
        try:
            yield
        finally:
            stop.set()
            try:
                await asyncio.wait_for(task, timeout=p.shutdown_timeout_s)
            except (TimeoutError, asyncio.CancelledError):
                task.cancel()
            except Exception:
                pass  # already logged by on_done
            checks.clear()
            await producer.stop()
            _log.info("producer_stopped", **pipeline.stats.as_dict())
            telemetry.shutdown()

    app = FastAPI(
        title="SafeStream ingestion-producer",
        version=settings.service.service_version,
        lifespan=lifespan,
        docs_url=None,
        redoc_url=None,
        telemetry=NATIVE_TELEMETRY_OFF,
    )
    app.add_middleware(TelemetryMiddleware, tracer_name=service_name)
    app.include_router(build_health_router(checks))

    @app.get("/status", tags=["status"])
    async def status() -> dict[str, Any]:
        pipeline: IngestionPipeline | None = getattr(
            app.state, "pipeline", None
        )
        if pipeline is None:
            return {"state": "starting"}
        return {"state": "running", **pipeline.stats.as_dict()}

    return app
