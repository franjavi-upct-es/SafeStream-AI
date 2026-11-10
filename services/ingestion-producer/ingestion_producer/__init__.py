# services/ingestion-producer/ingestion_producer/__init__.py
"""SafeStream AI ingestion producer.

Streams text and images into the pipeline: images are uploaded to object
storage first, then a `content_event` is published to `content.raw`. When a
source carries reference labels (Jigsaw), a `ground_truth` event follows on
`content.ground_truth` (ADR-0009).
"""

__version__ = "0.1.0"
