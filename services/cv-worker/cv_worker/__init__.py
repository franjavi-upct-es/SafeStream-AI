# services/cv-worker/cv_worker/__init__.py
"""SafeStream AI image inference worker.

Consumes `content.raw`, reads each image event's `media_ref` from the
raw-media bucket (read-only identity), scores it with the model named in
models.yaml, stores the result in `model_results` and publishes it to
`content.cv.results`. Text events are skipped.
"""

__version__ = "0.1.0"
