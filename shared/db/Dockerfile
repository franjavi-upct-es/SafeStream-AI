# shared/db/Dockerfile
# One-shot `db-migrate` image: runs `safestream-db migrate` and exits.
# Build context: repository root.
#
#   docker build -f shared/db/Dockerfile .

ARG PYTHON_IMAGE=python:3.12.8-slim-bookworm

FROM ${PYTHON_IMAGE} AS builder

ARG UV_VERSION=0.11.32
RUN pip install --no-cache-dir "uv==${UV_VERSION}"

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/opt/venv

WORKDIR /src

COPY pyproject.toml uv.lock ./
COPY shared/python/pyproject.toml shared/python/pyproject.toml
COPY shared/db/pyproject.toml shared/db/pyproject.toml
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-install-workspace --package safestream-db

COPY shared/schemas shared/schemas
COPY shared/python shared/python
COPY shared/db shared/db
# --no-cache: uv only invalidates a cached wheel of a local package when its
# pyproject.toml changes, so a cache mount here would ship stale source.
# Third-party packages are already installed, so this builds only ours.
RUN uv sync --frozen --no-dev --no-editable --no-cache \
    --package safestream-db

FROM ${PYTHON_IMAGE}

LABEL org.opencontainers.image.title="safestream-db-migrate" \
    org.opencontainers.image.source="https://github.com/franjavi-upct-es/SafeStream-AI"

RUN groupadd --system app && useradd --system --gid app --no-create-home app

COPY --from=builder /opt/venv /opt/venv

ENV PATH="/opt/venv/bin:${PATH}" \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

USER app
WORKDIR /home/app

ENTRYPOINT ["safestream-db"]
CMD ["migrate"]
