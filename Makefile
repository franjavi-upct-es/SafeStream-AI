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
schemas-check: ## Validate JSON schemas and their examples fixtures
	$(UV) run python -m safestream_common.schemas check

.PHONY: test
test: ## Unit tests (no Docker required)
	$(UV) run pytest -m "not integration"

.PHONY: ci
ci: lint typecheck schemas-check test ## Everything CI runs, locally