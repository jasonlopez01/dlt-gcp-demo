.PHONY: setup install lint test start-api run-pipeline show-pipeline execute-job deploy_gcr deploy_gcrj help

# ── Help ──────────────────────────────────────────────────────────────────────

help: ## Show available commands
	@grep -E '^[a-zA-Z_-]+:.*##' Makefile | awk -F ':.*##' '{printf "  %-15s %s\n", $$1, $$2}'

# ── Setup ─────────────────────────────────────────────────────────────────────

setup: ## Install dependencies
	uv sync --group dev


install: ## Install CLI globally as editable (source changes apply immediately)
	uv tool install --editable .



# ── Serve ─────────────────────────────────────────────────────────────────────

# Usage:
#   make start-api                          # defaults to local.env
#   make start-api APP_CONFIG=stage.env

APP_CONFIG ?= local.env

start-api: ## Start the FastAPI server locally (APP_CONFIG=local.env)
	APP_CONFIG_FILE=$(APP_CONFIG) uv run uvicorn dlt_gcp_demo.main_api:app --reload --host 0.0.0.0 --port 8080


# ── Pipelines ─────────────────────────────────────────────────────────────────

# Usage:
#   make run-pipeline PIPELINE=rest_api_pokemon
#   make show-pipeline PIPELINE=rest_api_pokemon [APP_CONFIG=local.env]

run-pipeline: ## Run a dlt pipeline script (PIPELINE=<name> [APP_CONFIG=<file>])
ifndef PIPELINE
	$(error PIPELINE is required. Usage: make run-pipeline PIPELINE=rest_api_pokemon)
endif
	APP_CONFIG_FILE=$(APP_CONFIG) uv run python src/dlt_gcp_demo/dlt/$(PIPELINE).py

show-pipeline: ## Launch the dlt dashboard for a pipeline (PIPELINE=<name>)
ifndef PIPELINE
	$(error PIPELINE is required. Usage: make show-pipeline PIPELINE=rest_api_pokemon)
endif
	DESTINATION__DUCKDB__CREDENTIALS__DATABASE=$(CURDIR)/local_pipelines/$(PIPELINE).duckdb \
	uv run dlt pipeline --pipelines-dir $(CURDIR)/local_pipelines $(PIPELINE) show


# ── Lint ──────────────────────────────────────────────────────────────────────

lint: ## Lint and format with ruff
	uv run ruff check --fix .
	uv run ruff format .

# ── Test ──────────────────────────────────────────────────────────────────────

test: ## Run tests
	uv run pytest


# ── Deploy ────────────────────────────────────────────────────────────────────


# Usage:
#   make execute-job DEPLOY_CONFIG=prod.deploy.env [ARGS="items"]

execute-job: ## Execute an existing Cloud Run Job (DEPLOY_CONFIG=<file> [ARGS="<cli args>"])
ifndef DEPLOY_CONFIG
	$(error DEPLOY_CONFIG is required. Usage: make execute-job DEPLOY_CONFIG=prod.deploy.env)
endif
	bash ./scripts/execute_cloud_run_job.sh $(DEPLOY_CONFIG) $(ARGS)



# Usage:
#   make deploy_gcr DEPLOY_CONFIG=prod.deploy.env
deploy_gcr: ## Deploy to Cloud Run service (DEPLOY_CONFIG=<file>)
ifndef DEPLOY_CONFIG
	$(error DEPLOY_CONFIG is required. Usage: make deploy_gcr DEPLOY_CONFIG=prod.deploy.env)
endif
	bash ./scripts/deploy_cloud_run.sh $(DEPLOY_CONFIG)



# Usage:
#   make deploy_gcrj DEPLOY_CONFIG=prod.deploy.env
deploy_gcrj: ## Deploy to Cloud Run Job (DEPLOY_CONFIG=<file>)
ifndef DEPLOY_CONFIG
	$(error DEPLOY_CONFIG is required. Usage: make deploy_gcrj DEPLOY_CONFIG=prod.deploy.env)
endif
	bash ./scripts/deploy_cloud_run_job.sh $(DEPLOY_CONFIG)


