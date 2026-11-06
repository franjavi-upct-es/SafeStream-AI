# shared/python/safestream_common/__init__.py
"""Shared contracts and service plumbing for SafeStream AI.

Modules:
    config  -- environment-driven settings (service, Kafka, topics)
    logging -- structured JSON logs with trace correlation.
    tracing -- OpenTelemetry setup and Kafka header propagation
    schemas -- event contract models and JSON Schema validation
    kafka   -- contract-enforcing Kafka producer
    health  -- /healthz and /readyz router
"""

__version__ = "0.1.0"
