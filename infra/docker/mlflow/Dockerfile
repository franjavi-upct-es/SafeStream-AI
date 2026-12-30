# infra/docker/mlflow/Dockerfile
# MLflow tracking server and model registry, with the PostgreSQL and S3
# drivers the official image leaves out (ADR-0021).
#
#   docker build infra/docker/mlflow

ARG PYTHON_IMAGE=python:3.12.8-slim-bookworm
FROM ${PYTHON_IMAGE}

# Keep in step with mlflow-skinny in uv.lock.
ARG MLFLOW_VERSION=3.19.0

RUN pip install --no-cache-dir \
  "mlflow==${MLFLOW_VERSION}" \
  "psycopg[binary]>=3.2,<4" \
  "boto3>=1.35,<2"

RUN groupadd --system app && useradd --system --gid app --create-home app
USER app
WORKDIR /home/app

# Only the tracker and registry are used. The job runners (LLM evaluation) are
# half a dozen processes that do not fit in the container's memory limit.
ENV PYTHONUNBUFFERED=1 \
  MLFLOW_DISABLE_TELEMETRY=true \
  MLFLOW_SERVER_ENABLE_JOB_EXECUTION=false \
  MLFLOW_ENABLE_AI_GATEWAY=false

EXPOSE 5000
ENTRYPOINT ["mlflow", "server"]
