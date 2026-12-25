# services/embedding-worker/Dockerfile
# Build context: repository root.
# 
#   docker build -f services/embedding-worker/Dockerfile .

ARG PYTHON_IMAGE=python:3.12.8-slim-bookworm

# ---------------------------------------------------------------------------
# Builder: exactly what uv.lock pins (CPU-only torch, senctence-transformers,
# qdrant client) into /opt/venv.
# ---------------------------------------------------------------------------
FROM ${PYTHON_IMAGE} AS builder

ARG UV_VERSION=0.11.32
RUN pip install --no-cache-dir "uv==${UV_VERSION}"

ENV UV_COMPILE_BYTECODE=1 \
  UV_LINK_MODE=copy \
  UV_PYTHON_DOWNLOADS=never \
  UV_PROJECT_ENVIRONMENT=/opt/venv

WORKDIR /src

# 1) Third-party dependencies, cached until the lockfile changes. uv needs the
#    pyproject.toml of this package and of its workspace dependencies only.
COPY pyproject.toml uv.lock ./
COPY shared/python/pyproject.toml shared/python/pyproject.toml
COPY shared/db/pyproject.toml shared/db/pyproject.toml
COPY shared/vectors/pyproject.toml shared/vectors/pyproject.toml
COPY ml/pyproject.toml ml/pyproject.toml
COPY services/embedding-worker/pyproject.toml services/embedding-worker/pyproject.toml
RUN --mount=type=cache,target=/root/.cache/uv \
  uv sync --frozen --no-dev --no-install-workspace \
  --package safestream-embedding-worker

# 2) Workspace packages, non-editable (schemas and migrations travel inside
#    the wheels).
COPY shared/schemas shared/schemas
COPY shared/python shared/python
COPY shared/db shared/db
COPY shared/vectors shared/vectors
COPY ml/safestream_ml ml/safestream_ml
COPY services/embedding-worker services/embedding-worker
# --no-cache: uv only invalidates a cached wheel of a local package when its
# pyproject.toml changes, so a cache mount here would ship stale source.
# Third-party packages are already installed, so this builds only ours.
RUN uv sync --frozen --no-dev --no-editable --no-cache \
  --package safestream-embedding-worker

# ---------------------------------------------------------------------------
# Runtime 
# ---------------------------------------------------------------------------
FROM ${PYTHON_IMAGE}

LABEL org.opencontainers.image.title="safestream-embedding-worker" \
  org.opencontainers.image.source="https://github.com/franjavi-upct-es/SafeStream-AI"

RUN groupadd --system app && useradd --system --gid app --no-create-home app \
  && mkdir -p /cache/huggingface && chown app:app /cache/huggingface

COPY --from=builder /opt/venv /opt/venv

# Hub downloads go to a volume (Compose: hf_cache) so restarts reuse them.
ENV PATH=/opt/venv/bin:$PATH \
  PYTHONDONTWRITEBYTECODE=1 \
  PYTHONUNBUFFERED=1 \
  HF_HOME=/cache/huggingface \
  HF_HUB_DISABLE_TELEMETRY=1 \
  HF_HUB_DISABLE_PROGRESS_BARS=1 \
  TRANSFORMERS_VERBOSITY=error \
  TOKENIZERS_PARALLELISM=false

USER app
WORKDIR /home/app

ENTRYPOINT ["embedding-worker"]
