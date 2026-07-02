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
  execute-job     Execute an existing Cloud Run Job (DEPLOY_CONFIG=<file> [ARGS="<cli args>"])
  deploy_gcr      Deploy to Cloud Run service (DEPLOY_CONFIG=<file>)
  deploy_gcrj     Deploy to Cloud Run Job (DEPLOY_CONFIG=<file>)
```


## 🦆 Pipelines

dlt pipelines live in `src/dlt_gcp_demo/dlt/`. Each module declares a `PipelineSpec` (its `PIPELINE`); `registry.py` collects them and `run_pipeline` runs one by name. The CLI exposes this — running a pipeline goes through the registry, not a script file. Local pipeline state and the duckdb file land in `local_pipelines/` (configured via `APP_CONFIG.LOCAL_PIPELINES_DIR`).

```bash
APP_CONFIG_FILE=local.env uv run dlt-gcp-demo list-pipelines              # list registered pipelines
APP_CONFIG_FILE=local.env uv run dlt-gcp-demo run pokemon                 # extract + load
APP_CONFIG_FILE=local.env uv run dlt-gcp-demo run pokemon --row-limit 5   # capped dev/smoke run
APP_CONFIG_FILE=local.env uv run dlt-gcp-demo show pokemon                # open the dlt dashboard
```

All CLI commands address a pipeline by its short registry name (e.g. `pokemon`); the dlt `pipeline_name` (e.g. `rest_api_pokemon`) is an internal detail of the spec that names the duckdb file and local state dir.

**Adding a pipeline:** define a `PipelineSpec` in a new module under `src/dlt_gcp_demo/dlt/` and add it to `REGISTRY` in `registry.py`; the shared orchestration (destination, dataset, audit table, optional validation) is handled by `run_pipeline`.

### Load strategies (demonstrated)

The registered pipelines intentionally cover different data shapes and load strategies:

| Pipeline | Source | Data | Load strategy |
|---|---|---|---|
| `pokemon` | PokeAPI | nested reference catalog | full replace (`refresh="drop_resources"`) |
| `tickers` | Marketstack | ticker reference metadata | full replace |
| `weather_forecast` | Open-Meteo | rolling 7-day forecast | **append** snapshots stamped with an `as_of` timestamp |
| `weather_history` | Open-Meteo | historical archive (immutable past) | **incremental** — resume by date + `merge` (idempotent) |
| `stocks` | Marketstack | EOD prices + splits + dividends | **incremental** multi-resource — cursor + `merge` + `lookback_days` |

**Incremental loading & late-arriving data.** `weather_history` and `stocks` resume from a per-resource cursor (the newest date loaded, tracked in dlt resource state) and only fetch new days, using `write_disposition="merge"` so re-runs never duplicate. `PipelineSpec.lookback_days` re-fetches that many days *before* the cursor each run so `merge` re-applies late-arriving or corrected source data — a lever for sources that revise recent values (stock prices get split/dividend-adjusted; the `stocks` pipeline uses `lookback_days=3`). Verified: with `lookback_days=1` a re-run re-loads the last 2 days, `lookback_days=3` re-loads the last 4, and the table stays idempotent (no duplicates) at any window size.

### Staging format & nested data (BigQuery)

When a `BIGQUERY_STAGING_BUCKET` is set, dlt bulk-loads via GCS, and each pipeline picks a staged file format through `PipelineSpec.loader_file_format`:

- **`parquet`** (default) — most efficient; best for flat/scalar or normalized schemas.
- **`jsonl`** — needed for pipelines that keep nested data as JSON columns (via `max_table_nesting=0`), because BigQuery can't load a `json`-typed column from parquet. Yields native BigQuery `JSON` columns (e.g. the `pokemon` pipeline).

How much to normalize is a per-pipeline data-modeling choice. dlt has **no native BigQuery `RECORD`/`STRUCT`/`REPEATED` type** — nested data lands one of these ways:

- **Child tables** — parquet, fully normalized (dlt default, `max_table_nesting` > 0).
- **`JSON` column** — jsonl staging; keeps nested payloads as native BigQuery `JSON` (queryable with `JSON_VALUE`/`JSON_QUERY`). This is what the `pokemon` pipeline does.
- **Native nested fields** (`RECORD`/`REPEATED`) — only for **Arrow-backed** sources via parquet + `autodetect_schema`; **not** available for Python-dict sources like our REST pipelines (they degrade to `STRING`).

We use **jsonl → native `JSON`** for nested-heavy pipelines. First-class native nesting for dict sources is a dlt roadmap item, not yet supported — see the [BigQuery destination docs](https://dlthub.com/docs/dlt-ecosystem/destinations/bigquery) and dlt issues [#1592](https://github.com/dlt-hub/dlt/issues/1592) / [#4042](https://github.com/dlt-hub/dlt/issues/4042).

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
│   │   └── pipelines.py     # list/run pipeline endpoints
│   ├── main_cli.py          # Typer CLI entrypoint
│   ├── cli/
│   │   └── commands.py      # run / list-pipelines / show
│   ├── dlt/                 # pipelines + shared runner
│   │   ├── base.py          # PipelineSpec, PipelineRunResult, destination/staging
│   │   ├── registry.py      # REGISTRY + run_pipeline
│   │   ├── rest_api_pokemon.py
│   │   ├── weather.py       # weather_forecast + weather_history
│   │   └── marketstack.py   # stocks + tickers
│   ├── app/                 # reserved for application models/logic
│   ├── utils/               # GCP auth, Secret Manager, caching helpers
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

**This project implements that pattern** (rather than dlt's usual toml/env-var secrets):

- `utils/gcp_secrets.get_secret(secret_id)` reads a secret from **GCP Secret Manager** at runtime, using the same identity as BigQuery — impersonating `BIGQUERY_SERVICE_ACCOUNT` locally, ADC / Workload Identity when deployed (the service account needs `roles/secretmanager.secretAccessor`).
- Config holds only the secret **id**, not the value — e.g. `MARKETSTACK_API_KEY_SECRET="marketstack-api-key"`. The `stocks` / `tickers` pipelines resolve the Marketstack API key this way inside the source, so the key never touches a file.