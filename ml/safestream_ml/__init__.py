# ml/safestream_ml/__init__.py
"""Model code for SafeStream AI.

    config               models.yaml: which model each worker serves, pinned
    loading              hf:// and file:// model sources
    inference/           text and image predictors used by the workers
    training/            offline fine-tuning entry points
    evaluation/          metrics for training reports (and later, analytics)
    testing              tiny random models for tests and CI (never deployed)

Model weights are never committed (rule 2): they are downloaded into the
Hugging Face cache, mounted from `data/models/`, or (Phase 5) served by MLflow.
"""

__version__ = "0.1.0"
