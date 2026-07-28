.PHONY: setup install lint test start-api execute-job invoke-api deploy_gcr deploy_gcrj help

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


submit-batch: ## Submit a one-off Cloud Batch run of the CLI (DEPLOY_CONFIG=<file> ARGS="run <pipeline> ...")
ifndef DEPLOY_CONFIG
	$(error DEPLOY_CONFIG is required. Usage: make submit-batch DEPLOY_CONFIG=stage.deploy.env ARGS="run pokemon --full")
endif
	bash ./scripts/submit_cloud_batch_job.sh $(DEPLOY_CONFIG) $(ARGS)


# Usage:
#   make invoke-api DEPLOY_CONFIG=stage.deploy.env ARGS="--list"
#   make invoke-api DEPLOY_CONFIG=stage.deploy.env ARGS="pokemon --full"
#   make invoke-api DEPLOY_CONFIG=stage.deploy.env ARGS="stocks --start 2024-01-01 --end 2024-03-01"

invoke-api: ## Call the deployed Cloud Run API behind IAM (DEPLOY_CONFIG=<file> ARGS="<pipeline> [flags] | --health | --list")
ifndef DEPLOY_CONFIG
	$(error DEPLOY_CONFIG is required. Usage: make invoke-api DEPLOY_CONFIG=stage.deploy.env ARGS="pokemon --full")
endif
	bash ./scripts/invoke_cloud_run.sh $(DEPLOY_CONFIG) $(ARGS)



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


create-tasks-queue: ## Create/update the Cloud Tasks backfill queue (DEPLOY_CONFIG=<file>)
ifndef DEPLOY_CONFIG
	$(error DEPLOY_CONFIG is required. Usage: make create-tasks-queue DEPLOY_CONFIG=stage.deploy.env)
endif
	bash ./scripts/create_cloud_tasks_queue.sh $(DEPLOY_CONFIG)


create-staging-bucket: ## Create/update the GCS staging bucket (DEPLOY_CONFIG=<file>)
ifndef DEPLOY_CONFIG
	$(error DEPLOY_CONFIG is required. Usage: make create-staging-bucket DEPLOY_CONFIG=stage.deploy.env)
endif
	bash ./scripts/create_staging_bucket.sh $(DEPLOY_CONFIG)


# ── Pipelines ─────────────────────────────────────────────────────────────────

# Pipelines run through the CLI (registry-backed), addressed by their short name:
#   APP_CONFIG_FILE=local.env uv run dlt-gcp-demo list-pipelines
#   APP_CONFIG_FILE=local.env uv run dlt-gcp-demo run pokemon [--row-limit N | --full]
#   APP_CONFIG_FILE=local.env uv run dlt-gcp-demo show pokemon   # dlt dashboard