# ADR-0013: Config-driven Hugging Face models, pinned pretrained defaults

- **Status:** Proposed
- **Date:** 2026-11-14
- **Related:** ROADMAP.md Phase 2; ADR-0006; `shared/config/models.yaml`,
  `ml/safestream_ml/`

## Context

Phase 2 asks for an NLP worker with a "fine-tuned DistilBERT baseline" and a CV
worker with a "ViT/CNN baseline". No fine-tuned model exists yet, and the Jigsaw
training data must be downloaded by the maintainer under Kaggle's terms (rule 2
forbids committing it). An earlier v2 plan recommended a multilingual encoder
(XLM-RoBERTa or mDeBERTa). The MLflow model registry arrives in Phase 5. The
workers must run on CPU locally.

## Decision

1. **Workers are model-agnostic.** They serve any Hugging Face
   sequence-classification (text) or image-classification model described in
   `models.yaml` (`MODELS_CONFIG_PATH`): `name`, `uri` (`hf://org/repo` or
   `file:///path`), a **pinned commit `revision`** for Hub models, `task`
   (`multi_label` → sigmoid, `single_label` → softmax), `label_map` and
   `ignore_labels`. Labels are validated against the model at load time.
2. **Pretrained defaults until the baseline is trained:**
    - text: `unitary/toxic-bert` @ `4d6c22e` (BERT-base, Apache-2.0); its six
      outputs are exactly the Jigsaw taxonomy of `content.ground_truth`;
    - image: `Falconsai/nsfw_image_detection` @ `96cb0d0` (ViT, Apache-2.0),
      `normal` ignored, so it scores `nsfw` only.
3. **The DistilBERT baseline** is produced by
   `safestream_ml.training.nlp_finetune` on the maintainer's Jigsaw copy and
   served by pointing `models.yaml` at its directory (`file:///models/...`).
   `cv_finetune` does the same for a folder-per-class image set.
4. **The recorded `model.version`** is the pinned revision (or an explicit
   `version` for local models), so every result names exact weights.
5. **CPU PyTorch wheels** from the PyTorch index; weights are cached in a Docker
   volume (`hf_cache`); each worker runs one warm-up inference before it reports
   ready.
6. **Tests and CI use tiny random models** (`safestream_ml.testing`) with the
   production label sets, so no weights are downloaded or committed.

## Consequences

- Swapping or upgrading a model is a configuration change plus a restart.
- The first start downloads ~800 MB; later starts load from the cache.
- Results from different models are not comparable; `model.version` makes that
  visible. A model change does **not** re-score history, because idempotency is
  per `(idempotency_key, worker)` (ADR-0014); a deliberate backfill job belongs
  with the Phase 5 retraining loop.
- The default image model covers sexual content only; violence, gore, hate
  symbols and other categories need a fine-tuned or additional model.
- The text default is English-only BERT, not DistilBERT and not multilingual.
  Throughput and language coverage are revisited in model-quality work.
- Worker images are ~1.9 GB (PyTorch CPU alone is ~800 MB).

## Alternatives considered

- **Block Phase 2 until DistilBERT is fine-tuned:** stalls the pipeline on data
  access; the plumbing does not depend on which weights are served.
- **Multilingual now** (e.g. `unitary/multilingual-toxic-xlm-roberta`): about
  twice the size and latency on CPU; better decided with an evaluation set.
- **MLflow `models:/` URIs now:** needs the registry service (Phase 5); the URI
  scheme is designed to add it without changing workers.
- **ONNX Runtime / quantisation:** faster CPU inference; a Phase 6 tuning option
  once latency is measured under load.
