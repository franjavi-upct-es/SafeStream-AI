# services/mlops-worker/mlops_worker/__init__.py
"""SafeStream AI model monitoring and data retention (ADR-0021, ADR-0022).

The only consumer of `content.ground_truth` (ADR-0009). It observes: it never
publishes a verdict, changes a threshold or deploys a model.
"""

__version__ = "0.1.0"
