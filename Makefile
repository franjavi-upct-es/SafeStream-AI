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
typecheck: ## mypy (strict) over the shared library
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

.PHONY: up
up: env-check ## Start COMPOSE_PROFILES (core by default) and wait until healthy
	docker compose up --detach --build --wait --wait-timeout 300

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
smoke: env-check ## Integration smoke test against the running stack
	set -a && . ./.env && set +a && $(UV) run pytest -m integration tests/integration
