# DLT GCP Demo

A demo project deploying Data Load Tool (DLT) on GCP .

## 📋 Prerequisites

- [Python 3.10+](https://www.python.org/downloads/)
- [uv](https://docs.astral.sh/uv/getting-started/installation/)
- [Google Cloud SDK (gcloud)](https://cloud.google.com/sdk/docs/install)

## 🚀 Setup

```bash
make setup
```

## 🛠️ Commands

Run `make help` to see all available commands:

```
  setup           Install dependencies
  lint            Lint and format with ruff
  test            Run tests
  start-api       Start the FastAPI server locally (APP_CONFIG=local.env)
  run-pipeline    Run a dlt pipeline script (PIPELINE=<name> [APP_CONFIG=<file>])
  show-pipeline   Launch the dlt dashboard for a pipeline (PIPELINE=<name>)
  execute-job     Execute an existing Cloud Run Job (DEPLOY_CONFIG=<file> [ARGS="<cli args>"])
  deploy_gcr      Deploy to Cloud Run service (DEPLOY_CONFIG=<file>)
  deploy_gcrj     Deploy to Cloud Run Job (DEPLOY_CONFIG=<file>)
```


## 🦆 Pipelines

dlt pipeline scripts live in `src/dlt_gcp_demo/dlt/`. Local pipeline state and the duckdb file land in `local_pipelines/` (configured via `APP_CONFIG.LOCAL_PIPELINES_DIR`).

```bash
make run-pipeline PIPELINE=rest_api_pokemon          # extract + load
make show-pipeline PIPELINE=rest_api_pokemon         # open the dlt dashboard
```

**Naming convention:** the script filename must match the `pipeline_name` passed to `dlt.pipeline(...)`. `make run-pipeline` resolves `PIPELINE` to `src/dlt_gcp_demo/dlt/<PIPELINE>.py`; `make show-pipeline` passes the same value to the dlt CLI, which reads pipeline state from `local_pipelines/<PIPELINE>/`. Keeping the two aligned lets a single `PIPELINE=` argument drive both targets.

## 🔌 Interfaces

This project includes two interfaces:

- **API** — [FastAPI](https://fastapi.tiangolo.com) application served via Cloud Run (`src/dlt_gcp_demo/main_api.py`)
- **CLI** — [Typer](https://typer.tiangolo.com) command-line app for Cloud Run Jobs (`src/dlt_gcp_demo/main_cli.py`)

## 📁 Project Structure

```
dlt-gcp-demo/
├── deploy_configs/          # Per-environment deploy settings
│   ├── stage.deploy.env
│   └── prod.deploy.env
├── scripts/                 # Deployment scripts
│   ├── deploy_cloud_run.sh
│   ├── deploy_cloud_run_job.sh
│   └── execute_cloud_run_job.sh
├── src/dlt_gcp_demo/
│   ├── __init__.py
│   ├── main_api.py          # FastAPI entrypoint
│   ├── api/
│   │   └── router.py
│   ├── main_cli.py          # Typer CLI entrypoint
│   ├── cli/
│   │   └── commands.py
│   ├── app/                 # Core business logic
│   │   └── models.py
│   └── config/              # App and environment config
│       ├── app_config.py
│       ├── gcp_env.py
│       ├── logging_config.py
│       └── app_configs/
│           ├── local.env
│           ├── stage.env
│           └── prod.env
├── tests/
├── Makefile
├── Procfile
└── pyproject.toml
```

## ⚙️ Configuration

This project uses two layers of configuration files:

- **App configs** (`src/dlt_gcp_demo/config/app_configs/*.env`) — Application-level settings (feature flags, external service URLs, etc.) loaded at runtime via `APP_CONFIG_FILE`.
- **Deploy configs** (`deploy_configs/*.deploy.env`) — Infrastructure and deployment settings (GCP project, region, resource limits, etc.) used by the deployment scripts.

Both have per-environment variants: `local`, `stage`, and `prod`.

### 🔒 .env Files and Secrets
**⚠️By default none of the .env files are gitignored and will be included in the git history, do not store senstive credentials there.**

`.env` files are useful for specifying service and deployment configuration. Having a set of files make it easy to see and change values across environments - like certain constants, deployment settings, etc. Exactly the kinf of thing we want to be version-tracked and reviewable in PRs.

Any secrets needed should be managed via a secret manager (e.g., GCP Secret Manager) and fetched at runtime, rather than stored in static configuration files. Instead of specifying an API key or database password in a `.env` file, specify the secret's URI, ID, or resource path so it can be securely fetched at runtime. If secrets in a local file are needed, a gitignored file like `secrets.env` or `secrets.prod.env` could be added.