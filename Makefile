.DEFAULT_GOAL := help
PY ?= python3

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

install: ## Install the package and dev tools (versions pinned by constraints.txt)
	$(PY) -m pip install -c constraints.txt -e ".[dev]"

lock: ## Re-resolve constraints.txt after changing dependencies in pyproject.toml
	uv pip compile pyproject.toml --extra dev --universal --python-version 3.12 -o constraints.txt

lint: ## Ruff lint + format check
	ruff check . && ruff format --check .

typecheck: ## mypy --strict on src/
	mypy

dbt-parse: ## Build the dbt manifest Dagster loads
	cd dbt && dbt parse --profiles-dir .

test: dbt-parse ## Full test suite incl. end-to-end pipeline run
	$(PY) -m pytest --cov=gbfs_lakehouse --cov-report=term-missing

test-fast: ## Unit tests only
	SKIP_E2E=1 $(PY) -m pytest

demo: ## Offline demo: 7 days of synthetic history -> dbt build -> data/hourly_profile.png
	gbfs-lakehouse backfill-synthetic --days 7 --every-minutes 15
	cd dbt && dbt build --profiles-dir .
	$(PY) scripts/plot_profile.py data/hourly_profile.png

ingest: ## Poll the live operators in config/systems.yml once
	gbfs-lakehouse ingest

ui: ## Dagster UI on http://localhost:3000
	mkdir -p .dagster && DAGSTER_HOME=$$PWD/.dagster dagster dev -m gbfs_lakehouse.definitions

up: ## Webserver + daemon with schedules (docker compose)
	docker compose up --build -d

down: ## Stop the stack
	docker compose down

clean: ## Remove local data and build artefacts
	rm -rf data .dagster dbt/target dbt/logs .pytest_cache .mypy_cache .ruff_cache .coverage

.PHONY: help install lock lint typecheck dbt-parse test test-fast demo ingest ui up down clean
