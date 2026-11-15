# services/nlp-worker/nlp_worker/__init__.py
"""SafeStream AI text inference worker.

Consumes `content.raw`, scores text events with the model named in
models.yaml, stores each result in `model_results` and publishes it to
`content.nlp.results`. Image events are skipped; undecodable or permanently
failing events go to `content.dlq`.
"""

__version__ = "0.1.0"
