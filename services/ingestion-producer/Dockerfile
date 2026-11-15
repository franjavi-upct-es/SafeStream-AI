# services/ingestion-producer/Dockerfile
# Build context: repository root (the service depends on the shared library
# and the workspace lockfile).
#
#   docker build -f services/ingestion-producer/Dockerfile .

ARG PYTHON_IMAGE=python:3.12.8-slim-bookworm

# ---------------------------------------------------------------------------
# Builder: resolve exactly what uv.lock pins into /opt/venv.
# ---------------------------------------------------------------------------
FROM ${PYTHON_IMAGE} AS builder

ARG UV_VERSION=0.11.32
RUN pip install --no-cache-dir "uv==${UV_VERSION}"

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/opt/venv

WORKDIR /src

# 1) Third-party dependencies only, cached until the lockfile changes. uv
#    needs the pyproject.toml of this package and of its workspace
#    dependencies only.
COPY pyproject.toml uv.lock ./
COPY shared/python/pyproject.toml shared/python/pyproject.toml
COPY services/ingestion-producer/pyproject.toml services/ingestion-producer/pyproject.toml
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-install-workspace \
    --package safestream-ingestion-producer

# 2) The workspace packages themselves, installed non-editable so the runtime
#    image needs no source tree. The schemas travel inside the wheel.
COPY shared/schemas shared/schemas
COPY shared/python shared/python
COPY services/ingestion-producer services/ingestion-producer
# --no-cache: uv only invalidates a cached wheel of a local package when its
# pyproject.toml changes, so a cache mount here would ship stale source.
# Third-party packages are already installed, so this builds only ours.
RUN uv sync --frozen --no-dev --no-editable --no-cache \
    --package safestream-ingestion-producer

# ---------------------------------------------------------------------------
# Runtime: slim Python, the venv, a non-root user. No compilers, no uv.
# ---------------------------------------------------------------------------
FROM ${PYTHON_IMAGE}

LABEL org.opencontainers.image.title="safestream-ingestion-producer" \
    org.opencontainers.image.source="https://github.com/franjavi-upct-es/SafeStream-AI"

RUN groupadd --system app && useradd --system --gid app --no-create-home app

COPY --from=builder /opt/venv /opt/venv

ENV PATH="/opt/venv/bin:${PATH}" \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

USER app
WORKDIR /home/app

ENTRYPOINT ["ingestion-producer"]
