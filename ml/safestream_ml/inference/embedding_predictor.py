# ml/safestream_ml/inference/embedding_predictor.py
"""Sentence embeddings over any SentenceTransformer model (ADR-0016).

Vectors are L2-normalized, so the cosine similarity Qdrant reports equals
their dot product and lies in [-1, 1].
"""

from collections.abc import Sequence
from typing import Any

from safestream_ml.config import ModelSpec
from safestream_ml.loading import resolve, route_library_logs_to_root


class EmbeddingDimensionMismatch(ValueError):
    """The model's vector size differs from `dimension` in models.yaml."""


class TextEmbedder:
    """Batch text -> unit vectors. Thread-safe for inference."""

    def __init__(self, spec: ModelSpec, model: Any) -> None:
        self.spec = spec
        self._model = model
        self._model.max_seq_length = spec.max_length
        size = model.get_embedding_dimension()
        if size is None:  # pragma: no cover - every pooled model reports it
            raise EmbeddingDimensionMismatch(f"{spec.name}: unknown dimension")
        if spec.dimension is not None and size != spec.dimension:
            raise EmbeddingDimensionMismatch(
                f"{spec.name}: model produces {size}-d vectors, "
                f"models.yaml declares {spec.dimension}"
            )
        self.dimension = int(size)

    @classmethod
    def load(cls, spec: ModelSpec) -> "TextEmbedder":
        """Blocking: may download weights. Call from a worker thread."""
        # Imported here: sentence-transformers pulls in scikit-learn and
        # scipy, which only the embedding worker needs.
        from sentence_transformers import SentenceTransformer

        route_library_logs_to_root()
        source = resolve(spec)
        model = SentenceTransformer(
            source.name_or_path,
            device="cpu",
            revision=source.revision,
            local_files_only=source.local_files_only,
        )
        return cls(spec, model)

    def warm_up(self) -> None:
        """One throwaway inference so torch's lazy start-up is paid early."""
        self.embed(["warm-up"])

    def embed(self, texts: Sequence[str]) -> list[list[float]]:
        if not texts:
            return []
        vectors = self._model.encode(
            list(texts),
            batch_size=32,
            normalize_embeddings=True,
            convert_to_numpy=True,
            show_progress_bar=False,
        )
        return [[float(x) for x in row] for row in vectors]
