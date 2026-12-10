# Single entry point for the project. Run `make help` to list targets.
SHELL := /bin/bash
PY    := poetry run
CLI   := $(PY) olist-pipeline

.DEFAULT_GOAL := help
.PHONY: help install up down init run rerun delta-demo replay export dashboard profile alerts-demo test test-unit lint fmt clean-db

help: ## List available targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS=":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

install: ## Install Python dependencies (Poetry)
	poetry install

up: ## Start PostgreSQL (docker compose) and wait until healthy
	docker compose up -d --wait

down: ## Stop PostgreSQL (data volume is kept)
	docker compose down

init: ## Apply database migrations
	$(CLI) init-db

run: ## Run the pipeline on data/raw (landing -> bronze -> silver -> gold -> exports -> dashboard)
	$(CLI) run

rerun: ## Re-run the same delivery forcing full reprocessing (proves idempotency: expect 0 changes)
	$(CLI) run --force

delta-demo: ## Build a CDC delta from the last accepted delivery and run it
	$(CLI) make-delta --out data/deliveries/demo_delta
	$(CLI) run --input data/deliveries/demo_delta

replay: ## Rebuild the whole database from the landing archive (no re-download)
	$(CLI) replay

export: ## Re-export the three answers to results/
	$(CLI) export

dashboard: ## Regenerate reports/dashboard.html
	$(CLI) dashboard

profile: ## Profile the raw Olist files (prints data-quality tables)
	$(PY) python scripts/profile_olist.py data/raw

alerts-demo: ## Simulate alert scenarios (log + webhook + email to a local Mailpit inbox) on the test DB
	docker compose --profile alerts up -d mailpit
	$(PY) python scripts/alerts_demo.py
	@echo "inbox: http://localhost:8025   (stop it with: docker compose --profile alerts stop mailpit)"

test: ## Run the full test-suite (needs `make up`)
	$(PY) pytest

test-unit: ## Run only the unit tests (no database needed)
	$(PY) pytest tests/unit

lint: ## Lint and check formatting
	$(PY) ruff check .
	$(PY) ruff format --check .

fmt: ## Auto-fix lint issues and format
	$(PY) ruff check --fix .
	$(PY) ruff format .

clean-db: ## Drop and recreate all pipeline schemas (landing files are kept)
	$(CLI) init-db --reset
