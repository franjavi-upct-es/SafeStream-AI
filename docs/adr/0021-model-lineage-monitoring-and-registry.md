# ADR-0021: Model lineage, drift monitoring and gated promotion

- **Status:** Accepted
- **Date:** 2026-12-26
- **Related:** ADR-0006, ADR-0009, ADR-0013, ADR-0015; ARCHITECTURE.md §9;
  `safestream_ml.registry`, `safestream_ml.evaluation`, `services/mlops-worker`,
  `shared/config/promotion.yaml`

## Context

Phase 5 asks for a model registry with promotion gates, drift checks, retraining
recommendations, a confusion matrix, and model versions that can be traced.
Results already record a model name and version, but nothing said what that
version was, and nobody consumed `content.ground_truth`.

## Decision

**Lineage.** Before consuming anything, each inference worker writes what it is
about to serve to `model_versions`: source, pinned revision and the SHA-256 of
its `models.yaml` entry. If the same version was registered with a different
entry, the worker refuses to start, as decision-engine does for policies
(ADR-0015). A decision leads to a model version, and from there to exact
weights.

**Registry.** MLflow keeps fine-tuned models: `make model-register` uploads a
training output with its report, `make model-promote` checks the gates. A
candidate becomes `champion` only if it passes every gate in `promotion.yaml`:

- enough validation rows;
- a macro ROC-AUC floor;
- recall floors for the categories that matter most;
- no clear loss against the current champion.

A metric that is missing counts as a failed gate.

**Promoting does not deploy.** Workers serve what `models.yaml` names.
`uri: models:/<name>/<version>` is accepted only with an exact version and the
SHA-256 of its files, and the worker checks that digest at every start. Changing
a model is a reviewed change to a file, and writing to the registry is not
enough to change what is served. Aliases such as `champion` are refused in
`models.yaml`, because they can move.

**Monitoring** runs in a new service, `mlops-worker`, the only consumer of
`content.ground_truth`. Every `MLOPS_INTERVAL_S` it checks each model version:

- **Drift.** The first `MLOPS_BASELINE_SIZE` results of a version are frozen as
  its baseline. Recent scores, and the length of incoming texts, are compared
  with it. Drift needs two signals at once: PSI of at least 0.10 (moderate) or
  0.25 (major), and a Kolmogorov-Smirnov p-value below 0.01. PSI measures the
  size of the change and KS whether it could be chance. Either alone gives false
  alarms.
- **Quality.** Where labels exist, scores become flags at the policy's review
  thresholds and are counted into confusion matrices. The final verdicts are
  scored the same way, as `pipeline`.

**Recommendations** are advice with reasons, never an action:

| Recommendation | When                                                                        |
| -------------- | --------------------------------------------------------------------------- |
| `retrain`      | a model's own scores drifted strongly, or F1 fell below `MLOPS_MIN_F1`      |
| `investigate`  | smaller drift, only the input changed, or the verdicts as a whole score low |
| `none`         | everything else, including "still collecting the baseline"                  |

Reports go to `model_reports`, to Prometheus and, through `GET /v1/models`, to
the Models view.

**`safestream-ml` is split into extras** (`inference`, `registry`), so
mlops-worker uses the evaluation code without installing PyTorch: its image is
about 330 MB instead of 2.3 GB.

## Consequences

- A baseline is only as good as the period it was taken in. A model first served
  during unusual traffic gets an unusual baseline.
- Drift in the embedding model is not measured: its output is neighbours, not
  scores.
- Images have no labels in the local stack, so the image model is checked for
  drift only.
- mlops-worker runs as one replica. Two would do the work twice, harmlessly.
- MLflow has no login here. It listens on loopback, checks the `Host` header,
  and cannot change what is served. A shared deployment needs authentication in
  front of it.

## Alternatives considered

- **Workers loading `models:/<name>@champion`:** promoting would deploy at the
  next restart, with nobody reviewing it, and replicas could disagree.
- **Evidently or a similar library:** a large dependency for two formulas that
  fit in a page and are tested against SciPy.
- **Drift from KS alone:** with thousands of samples every small change is
  "significant".
- **Retraining automatically:** labels come from datasets, not from this
  platform's users. A person should look first.
