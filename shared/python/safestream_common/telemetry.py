# shared/python/safestream_common/telemetry.py
"""One call to set up logs, traces and metrics (rule 10, ADR-0008, ADR-0020).

    telemetry = configure_telemetry(settings)   # once, at startup
    ...
    telemetry.shutdown()                        # flushes what is buffered

With `OTEL_ENABLED=true` the three signals go over OTLP/gRPC to one endpoint,
the OpenTelemetry Collector, which routes traces to Tempo, metrics to
Prometheus and logs to Loki. With it off nothing is exported, but spans still
exist, so trace ids keep appearing in the logs.

Logs are always written to stdout as JSON; the exported record carries the
same JSON line, so `docker compose logs` and Loki show the same thing. If the
Collector is down, exporters drop data after a bounded queue: telemetry never
slows down or stops moderation.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field

from opentelemetry import metrics as otel_metrics
from opentelemetry._logs import LogRecord as OtelLogRecord
from opentelemetry._logs import SeverityNumber
from opentelemetry.sdk._logs import LoggerProvider, LogRecordProcessor
from opentelemetry.sdk._logs.export import BatchLogRecordProcessor
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import (
    MetricReader,
    PeriodicExportingMetricReader,
)
from opentelemetry.sdk.trace import TracerProvider

from safestream_common.config import ServiceSettings
from safestream_common.logging import configure_logging, json_formatter
from safestream_common.tracing import configure_tracing, service_resource

_SEVERITY = {
    logging.DEBUG: SeverityNumber.DEBUG,
    logging.INFO: SeverityNumber.INFO,
    logging.WARNING: SeverityNumber.WARN,
    logging.ERROR: SeverityNumber.ERROR,
    logging.CRITICAL: SeverityNumber.FATAL,
}


class OtlpLogHandler(logging.Handler):
    """Forwards each record to an OTel logger as the JSON line stdout gets."""

    def __init__(self, provider: LoggerProvider, service_name: str) -> None:
        super().__init__()
        self._logger = provider.get_logger("safestream")
        self.setFormatter(json_formatter(service_name))
        # An exporter that fails logs about it; exporting that log would
        # fail again, forever.
        self.addFilter(lambda r: not r.name.startswith("opentelemetry"))

    def emit(self, record: logging.LogRecord) -> None:
        try:
            level = min(
                max(record.levelno // 10 * 10, logging.DEBUG), logging.CRITICAL
            )
            self._logger.emit(
                OtelLogRecord(
                    timestamp=int(record.created * 1e9),
                    severity_text=logging.getLevelName(level).lower(),
                    severity_number=_SEVERITY[level],
                    body=self.format(record),
                    attributes={"logger.name": record.name},
                )
            )
        except Exception:
            self.handleError(record)


@dataclass
class Telemetry:
    tracer_provider: TracerProvider
    meter_provider: MeterProvider | None = None
    logger_provider: LoggerProvider | None = None
    _log_handler: logging.Handler | None = field(default=None, repr=False)

    def shutdown(self) -> None:
        """Flush and stop every exporter. Safe to call more than once."""
        self.tracer_provider.shutdown()
        if self.meter_provider is not None:
            self.meter_provider.shutdown()
            self.meter_provider = None
        if self._log_handler is not None:
            logging.getLogger().removeHandler(self._log_handler)
            self._log_handler = None
        if self.logger_provider is not None:
            self.logger_provider.shutdown()
            self.logger_provider = None


def build_meter_provider(
    settings: ServiceSettings, *, reader: MetricReader | None = None
) -> MeterProvider:
    """A provider exporting over OTLP, or into `reader` (tests)."""
    if reader is None:
        from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import (
            OTLPMetricExporter,
        )

        reader = PeriodicExportingMetricReader(
            OTLPMetricExporter(endpoint=settings.otel_exporter_otlp_endpoint),
            export_interval_millis=settings.otel_metric_export_interval_ms,
        )
    return MeterProvider(
        resource=service_resource(settings), metric_readers=[reader]
    )


def build_logger_provider(
    settings: ServiceSettings, *, processor: LogRecordProcessor | None = None
) -> LoggerProvider:
    if processor is None:
        from opentelemetry.exporter.otlp.proto.grpc._log_exporter import (
            OTLPLogExporter,
        )

        processor = BatchLogRecordProcessor(
            OTLPLogExporter(endpoint=settings.otel_exporter_otlp_endpoint)
        )
    provider = LoggerProvider(resource=service_resource(settings))
    provider.add_log_record_processor(processor)
    return provider


def configure_telemetry(
    settings: ServiceSettings, *, tracer_provider: TracerProvider | None = None
) -> Telemetry:
    """Configure logging and install the global providers.

    `tracer_provider` is for tests: it replaces the global setup and nothing
    is exported.
    """
    configure_logging(settings.service_name, settings.log_level)
    if tracer_provider is not None:
        return Telemetry(tracer_provider)
    telemetry = Telemetry(configure_tracing(settings))
    if not settings.otel_enabled:
        return telemetry

    telemetry.meter_provider = build_meter_provider(settings)
    otel_metrics.set_meter_provider(telemetry.meter_provider)
    telemetry.logger_provider = build_logger_provider(settings)
    handler = OtlpLogHandler(telemetry.logger_provider, settings.service_name)
    logging.getLogger().addHandler(handler)
    telemetry._log_handler = handler
    return telemetry
