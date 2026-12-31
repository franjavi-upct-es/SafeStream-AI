# Makefile
# Developer entry points for SafeStream AI. Every target is a thin wrapper
# around uv / docker compose so CI and local runs execute the same commands.

.DEFAULT_GOAL := help
SHELL := /usr/bin/env bash

UV ?= uv

.PHONY: help
help: ## List available targets
	@grep -E '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

.PHONY: sync
sync: ## Install the workspace (all members + dev tools) from uv.lock
	$(UV) sync --frozen --all-packages

.PHONY: lock
lock: ## Re-resolve dependencies and update uv.lock
	$(UV) lock

.PHONY: lint
lint: ## Ruff lint + format check
	$(UV) run ruff check .
	$(UV) run ruff format --check .

.PHONY: format
format: ## Apply ruff fixes and formatting
	$(UV) run ruff check --fix .
	$(UV) run ruff format .

.PHONY: typecheck
typecheck: ## mypy (strict) over every workspace package
	$(UV) run mypy

.PHONY: schemas-check
schemas-check: ## Validate JSON Schemas and their example fixtures
	$(UV) run python -m safestream_common.schemas check

.PHONY: test
test: ## Unit tests (no Docker required)
	$(UV) run pytest -m "not integration"

.PHONY: ci
ci: lint typecheck schemas-check test ## Everything CI runs, locally

# --- Local stack (Docker Compose) ---------------------------------------------
# Compose reads `.env`; create it with `cp .env.example .env`.

.PHONY: env-check
env-check:
	@test -f .env || { echo "Missing .env - run: cp .env.example .env" >&2; exit 1; }

.PHONY: compose-config
compose-config: env-check ## Validate docker-compose.yml against .env
	docker compose config --quiet

.PHONY: build
build: env-check ## Build the images Compose needs
	docker compose build

.PHONY: image-check
image-check: env-check ## Verify built images contain the checked-out code
	set -a && . ./.env && set +a && infra/scripts/check-image-sources.sh

.PHONY: prepare-data
prepare-data: ## Create local data directories as the current user before Docker starts
	mkdir -p data/models data/jigsaw

.PHONY: up
up: env-check prepare-data ## Start COMPOSE_PROFILES (core by default) and wait until healthy
	docker compose up --detach --build --wait --wait-timeout 300

.PHONY: observability
observability: env-check prepare-data ## Everything plus Grafana, Prometheus, Loki, Tempo, MLflow
	COMPOSE_PROFILES=core,ml,observability OTEL_ENABLED=true \
	  docker compose up --detach --build --wait --wait-timeout 600

# `down` only acts on active profiles; "*" covers dev/ml/observability too.
.PHONY: down
down: ## Stop every profile of the stack (keeps volumes)
	docker compose --profile "*" down

.PHONY: clean
clean: ## Stop every profile and delete the stack's volumes
	docker compose --profile "*" down --volumes --remove-orphans

.PHONY: health
health: ## Show service health and init-job results
	infra/scripts/healthcheck.sh

.PHONY: logs
logs: ## Follow logs of all running services
	docker compose logs --follow --tail 100

.PHONY: smoke
smoke: env-check ## Integration tests against the running stack
	set -a && . ./.env && set +a && $(UV) run pytest -m integration tests/integration

.PHONY: latency
latency: env-check ## p50/p95/p99 latency report from model_results
	set -a && . ./.env && set +a && $(UV) run python tests/load/latency_report.py

# Dead letters (docs/runbooks/dlq-replay.md). Runs as the Kafka superuser: it
# is the operator's tool, not a service.
DLQ = set -a && . ./.env && set +a && \
  KAFKA_BOOTSTRAP_SERVERS="$${REDPANDA_EXTERNAL_ADVERTISED_HOST}:$${REDPANDA_KAFKA_HOST_PORT}" \
  KAFKA_CLIENT_ID=dlq-tool KAFKA_SASL_USERNAME=safestream-admin \
  KAFKA_SASL_PASSWORD="$${KAFKA_ADMIN_PASSWORD}" \
  $(UV) run python -m safestream_common.dlq

.PHONY: dlq
dlq: env-check ## List the dead letters (no user content)
	@$(DLQ) list

.PHONY: dlq-show
dlq-show: env-check ## One dead letter with its content: make dlq-show EVENT=<event id>
	@test -n "$(EVENT)" || { echo "usage: make dlq-show EVENT=<event id>" >&2; exit 1; }
	@$(DLQ) show "$(EVENT)"

.PHONY: dlq-replay
dlq-replay: env-check ## Send dead letters back: make dlq-replay ARGS="--error-type retries_exhausted --yes"
	@test -n "$(ARGS)" || { echo "usage: make dlq-replay ARGS=\"--event-id <id> | --error-type <type> | --service <name> | --topic <topic> [--yes]\"" >&2; exit 1; }
	@$(DLQ) replay $(ARGS)

# The demo producer is paused meanwhile: it would compete for the models.
# Uses the Jigsaw texts when data/jigsaw/train.csv exists.
LOAD_TEXTS ?= data/jigsaw/train.csv
LOAD_ARGS ?=
.PHONY: load-test
load-test: env-check ## Load test against the SLOs; report in data/load/ (LOAD_ARGS="--rates 5,10")
	@set -a && . ./.env && set +a; \
	running="$$(docker compose ps --status running --quiet ingestion-producer)"; \
	if [ -n "$$running" ]; then \
	  trap 'docker compose start ingestion-producer' EXIT; \
	  docker compose stop ingestion-producer; \
	fi; \
	$(UV) run python tests/load/load_test.py \
	  $(if $(wildcard $(LOAD_TEXTS)),--texts $(LOAD_TEXTS)) $(LOAD_ARGS)

# API clients live in PostgreSQL; the commands run inside the api-gateway
# container, with its (application role) credentials.
.PHONY: api-key
api-key: ## New API key: make api-key NAME=ui-fran SCOPES=read+audit ROLE=auditor
	@test -n "$(NAME)" && test -n "$(SCOPES)" || { echo "usage: make api-key NAME=<client> SCOPES=<scope>[+<scope>] [ROLE=viewer|auditor|supervisor|admin]" >&2; exit 1; }
	docker compose exec -T api-gateway python -m api_gateway.keys create \
	  --name "$(NAME)" --scopes "$(SCOPES)" $(if $(ROLE),--role "$(ROLE)")

.PHONY: api-keys
api-keys: ## List API clients (never their keys)
	docker compose exec -T api-gateway python -m api_gateway.keys list

.PHONY: api-key-revoke
api-key-revoke: ## Revoke an API client: make api-key-revoke NAME=ui-fran
	@test -n "$(NAME)" || { echo "usage: make api-key-revoke NAME=<client>" >&2; exit 1; }
	docker compose exec -T api-gateway python -m api_gateway.keys revoke --name "$(NAME)"

# --- UI -----------------------------------------------------------------------

.PHONY: ui-install
ui-install: ## Install the UI's locked npm dependencies
	cd ui && npm ci

.PHONY: ui-ci
ui-ci: ## UI lint, typecheck, tests and production build
	cd ui && npm run lint && npm run typecheck && npm test && npm run build

.PHONY: ui-dev
ui-dev: env-check ## Vite dev server proxying to the running gateway
	set -a && . ./.env && set +a && cd ui && \
	  VITE_API_PROXY_TARGET="http://$${HOST_BIND_ADDRESS}:$${GATEWAY_HTTP_HOST_PORT}" npm run dev -- --host "$${HOST_BIND_ADDRESS}"

# --- Models -------------------------------------------------------------------

.PHONY: models-tiny
models-tiny: ## Tiny random models + data/models/models.yaml (tests and CI only)
	$(UV) run python -m safestream_ml.testing data/models --container-root /models

# The registry runs in the `observability` profile. Registering and promoting
# never deploy: serving a model means editing shared/config/models.yaml.
MLFLOW_ENV = set -a && . ./.env && set +a && \
  export MLFLOW_TRACKING_URI="http://$${HOST_BIND_ADDRESS}:$${MLFLOW_HOST_PORT}" &&

.PHONY: model-register
model-register: env-check ## Upload a fine-tuned model: make model-register WORKER=nlp DIR=data/models/nlp-v2
	@test -n "$(WORKER)" && test -n "$(DIR)" || { echo "usage: make model-register WORKER=nlp|cv DIR=<model directory>" >&2; exit 1; }
	$(MLFLOW_ENV) $(UV) run python -m safestream_ml.registry register --worker "$(WORKER)" --model-dir "$(DIR)"

.PHONY: model-promote
model-promote: env-check ## Check the gates and set the champion: make model-promote WORKER=nlp VERSION=2
	@test -n "$(WORKER)" && test -n "$(VERSION)" || { echo "usage: make model-promote WORKER=nlp|cv VERSION=<n>" >&2; exit 1; }
	$(MLFLOW_ENV) $(UV) run python -m safestream_ml.registry promote --worker "$(WORKER)" --version "$(VERSION)"

.PHONY: model-list
model-list: env-check ## Registered versions: make model-list WORKER=nlp
	@test -n "$(WORKER)" || { echo "usage: make model-list WORKER=nlp|cv" >&2; exit 1; }
	$(MLFLOW_ENV) $(UV) run python -m safestream_ml.registry list --worker "$(WORKER)"
