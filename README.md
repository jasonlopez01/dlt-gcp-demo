# DLT GCP Demo

Demo running [data load tool (dlt)](https://dlthub.com) pipelines on Google Cloud. One registry-backed pipeline
runner ingests ten pipelines into BigQuery, and the same runner is deployed three ways (Cloud Run
service, Cloud Run job, Cloud Batch) to compare execution patterns and evaulate cost and scalability.

**What it ingests.** Six APIs, picked to span the auth models and data shapes a real warehouse has
to deal with:

| Platform | Data | Auth |
| --- | --- | --- |
| [Shopify](https://shopify.dev/docs/api/admin-graphql) Admin GraphQL | e-commerce orders, products, customers | OAuth client credentials, token exchanged at runtime |
| [Spotify](https://developer.spotify.com/documentation/web-api) Web API | top tracks per genre and market | OAuth client credentials, token exchanged at runtime |
| [Marketstack](https://marketstack.com) | EOD stock prices, splits, dividends, tickers | API key from Secret Manager |
| [Open-Meteo](https://open-meteo.com) | 7-day forecasts + historical archive | public, no auth |
| [PokeAPI](https://pokeapi.co) | deeply nested reference catalog | public, no auth |
| demo-data-api | users, orders, products, plus failure/rate-limit endpoints | private Cloud Run service behind IAM, called with an OIDC token |

Those span an unauthenticated public API, a key-based one, two OAuth token exchanges, and a private
GCP-to-GCP call, which is the point: the auth and retry handling lives in shared layers rather than
being rewritten per source.

It's a reference implementation rather than a tutorial: the interesting parts are that shared
orchestration layer and the operational concerns around it, not the individual sources.

## 🔍 What this demonstrates

**dlt patterns**

- A **pipeline registry** instead of per-pipeline entrypoints. A source declares a `PipelineSpec`;
  the shared runner supplies destination, dataset naming, run lock, retries, row caps, audit table,
  and post-load validation. Adding a source is one module plus one registry line.
- **Incremental loading** with per-resource cursors and `merge` write disposition, so re-runs never
  duplicate. A per-source `LOOKBACK_DAYS` re-scans recent data each run so corrections upstream
  (adjusted stock prices, edited Shopify orders) get re-applied.
- **Load strategies side by side**: full replace, append-only snapshots, and incremental merge, each
  chosen to fit the data's shape. See the [table below](#load-strategies-demonstrated).
- **Backfills** as inclusive date windows, and large ones split into sequential resumable chunks.
- **Intra-run parallelism** across a source's independent resources, applied centrally.
- **Staging format trade-offs** for BigQuery bulk loads (jsonl vs parquet), and the options for
  nested data given dlt has no native BigQuery `RECORD` type.

**GCP patterns**

- **One workload, three execution targets**: request-driven Cloud Run service, fire-and-poll Cloud
  Run job, and Cloud Batch on a Spot VM. Benchmarked against each other for cost and latency.
- **Secrets by reference**: config stores a Secret Manager secret *id*, never a value. Values are
  fetched at runtime, so no credential ever lands in a file or the git history.
- **Service-account auth end to end**: impersonation locally, ADC when deployed, and OIDC identity
  tokens for authenticated service-to-service calls into an IAM-gated Cloud Run service.
- **Async fan-out** of backfill chunks over Cloud Tasks, so no long HTTP connection is held.
- **Distributed run locking** via a GCS object, so overlapping runs of one pipeline fail fast
  instead of corrupting shared dlt state.
- **Structured logging** to Cloud Logging with trace correlation.
- **Reproducible teardown**: [`make destroy`](#-teardown) removes everything an environment
  deployed, so the demo can be stood up and torn down on demand.

**Engineering practice**

- A single HTTP seam owning retry, backoff, and 429 `Retry-After` handling for every source.
- Deliberate stress-test pipelines (`demo_api_flaky`, `demo_api_limited`) that exercise that policy
  against endpoints which fail and rate-limit on purpose.
- End-to-end duckdb tests pinning the merge, cursor, and lookback semantics.

## 📋 Prerequisites

- [Python 3.13+](https://www.python.org/downloads/)
- [uv](https://docs.astral.sh/uv/getting-started/installation/)
- [Google Cloud SDK (gcloud)](https://cloud.google.com/sdk/docs/install)

## 🚀 Setup

```bash
make setup
```

## 🛠️ Commands

Run `make help` to see all available commands:

```
  setup                  Install dependencies
  install                Install CLI globally as editable
  lint                   Lint and format with ruff
  test                   Run tests
  start-api              Start the FastAPI server locally (APP_CONFIG=local.env)
  execute-job            Execute an existing Cloud Run Job (DEPLOY_CONFIG=<file> [ARGS="<cli args>"])
  submit-batch           Submit a one-off Cloud Batch run of the CLI (DEPLOY_CONFIG=<file> ARGS="...")
  invoke-api             Call the deployed Cloud Run API behind IAM (DEPLOY_CONFIG=<file> ARGS="...")
  deploy_gcr             Deploy to Cloud Run service (DEPLOY_CONFIG=<file>)
  deploy_gcrj            Deploy to Cloud Run Job (DEPLOY_CONFIG=<file>)
  create-tasks-queue     Create/update the Cloud Tasks backfill queue (DEPLOY_CONFIG=<file>)
  create-staging-bucket  Create/update the GCS staging bucket (DEPLOY_CONFIG=<file>)
  destroy-plan           Preview what `make destroy` would delete (DEPLOY_CONFIG=<file>)
  destroy                Delete ALL deployed GCP resources for an env (DEPLOY_CONFIG=<file>)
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

**Adding a pipeline:** define a `PipelineSpec` in a new module under `src/dlt_gcp_demo/dlt/` and add it to `REGISTRY` in `registry.py`; the shared orchestration (destination, dataset, run lock, retries, row caps, audit table, optional validation) is handled by `run_pipeline`. A pipeline module only writes what is unique to its source:

- HTTP calls go through `http_client.request_json`, the one seam that owns the transient-failure policy. It's backed by dlt's retrying requests Client (pooled sessions, connection/5xx backoff, 429 Retry-After incl. HTTP-date, optional body-level retry predicates), configured with explicit args so dlt's toml/env config stays unused; pipeline modules write just their pagination shape.
- Incremental resources wrap their fetch in `base.incremental_rows`, which owns the whole cursor lifecycle (stored cursor, lookback re-scan, explicit backfill windows, row-cap-safe state commits). The module supplies a `fetch(start, end)` generator, the cursor field, and a lookback constant.
- Reference/forecast resources are plain generators; `write_disposition` + `refresh` pick the load strategy.

**Backfills:** `run <name> --start YYYY-MM-DD [--end YYYY-MM-DD]` loads exactly that inclusive date range on incremental pipelines (whole days everywhere; both bounds included). Reference/forecast pipelines reject a window. A backfill over old data never regresses the stored cursor.

**Large backfills (chunked):** `backfill <name> --start ... --end ... [--chunk-days N]` splits the window into consecutive sub-windows of `N` days (or the pipeline's `backfill_chunk_days`) and runs them **sequentially**, bounding per-chunk memory/time and making big backfills resumable (chunks merge-idempotently, so a re-run safely fills gaps a failed chunk left). Sequential is deliberate: parallel same-pipeline runs corrupt dlt's shared state (the run lock exists for this), so chunk *distribution* is a gated follow-up. The CLI/Job runs the chunks in one execution; the API exposes `POST /api/pipelines/{name}/backfills`, which enqueues one Cloud Task per chunk (each a short `POST /runs`) so no long HTTP connection is held — the queue's concurrency=1 keeps chunks sequential. The backfill endpoint is disabled (503) until Cloud Tasks is configured: `make create-tasks-queue DEPLOY_CONFIG=<env>`, grant the OIDC SA `run.invoker` on the service, set `CLOUD_TASKS_QUEUE` in the app config, and redeploy.

**Concurrency:** overlapping runs of the same pipeline are rejected by a per-pipeline run lock (a GCS lock object next to the staging data when deployed, a local lock file in dev); the second run fails fast with `ConcurrentRunError` (HTTP 409 via the API). Stale locks from crashed runs are broken automatically after 2 hours.

**Per-resource isolation** is handled at the orchestrator, not in-process: schedule resources as separate runs with `--resource <name>` (repeatable) so one resource's failure can't block the others, and re-run just the failed one the same way.

### Load strategies (demonstrated)

The registered pipelines intentionally cover different data shapes and load strategies:


| Pipeline                              | Source                    | Data                                | Load strategy                                                        |
| ------------------------------------- | ------------------------- | ----------------------------------- | -------------------------------------------------------------------- |
| `pokemon`                             | PokeAPI                   | nested reference catalog            | full replace (`refresh="drop_resources"`)                            |
| `tickers`                             | Marketstack               | ticker reference metadata           | full replace                                                         |
| `weather_forecast`                    | Open-Meteo                | rolling 7-day forecast              | **append** snapshots stamped with an `as_of` timestamp               |
| `spotify_genre_charts`                | Spotify Web API           | top tracks per genre & market       | **append** snapshots stamped with an `as_of` timestamp               |
| `weather_history`                     | Open-Meteo                | historical archive (immutable past) | **incremental** — resume by date + `merge` (idempotent)              |
| `stocks`                              | Marketstack               | EOD prices + splits + dividends     | **incremental** multi-resource — cursor + `merge` + lookback         |
| `shopify`                             | Shopify GraphQL           | orders, products & customers        | **incremental** — `updatedAt` cursor + `merge` + 7-day lookback      |
| `demo_api`                            | demo-data-api (Cloud Run) | users, orders & products            | **incremental** — GCP→GCP via OIDC, `updated_since` cursor + `merge` |
| `demo_api_flaky` / `demo_api_limited` | demo-data-api             | stress tests                        | append / replace behind retry + rate-limit handling, count-validated |


The two append-snapshot pipelines exist because their sources are **forward-only**: Open-Meteo's
forecast and Spotify's charts describe the present, with no queryable history, so each run is
stamped with an `as_of` timestamp and history accumulates in the warehouse.

**Incremental loading & late-arriving data.** The incremental pipelines (`weather_history`, `stocks`, `shopify`, `demo_api`) resume from a per-resource cursor (tracked in dlt resource state by the shared `incremental_rows` loop) and only fetch new data, using `write_disposition="merge"` so re-runs never duplicate. Each source's `LOOKBACK_DAYS` constant re-fetches that many days *before* the cursor each run so `merge` re-applies late-arriving or corrected source data — a lever for sources that revise recent values (stock prices get split/dividend-adjusted, so `stocks` uses 3; Shopify orders get edited for a while, so it uses 7). The merge/lookback/cursor semantics are pinned by end-to-end duckdb tests (`tests/unit/test_runner_e2e.py`).

**Intra-run parallelism.** A pipeline's independent resources extract concurrently in a thread pool instead of back-to-back. This is on by default (`PipelineSpec.parallelize=True`) and applied centrally in the runner via dlt's `source.parallelize()`, so every multi-resource source (pokemon's 6 catalogs; the 3 resources each of `stocks`/`demo_api`/`shopify`) benefits automatically; single-resource sources are unaffected. Set `parallelize=False` on a spec to opt out (e.g. resources that share one strict rate-limit bucket, where parallel requests just add backoff). The pool size is `PIPELINE_EXTRACT_WORKERS` (default 3, applied via `dlt.config`); lower it to ease off a rate-limited source or trim memory. Measured on `pokemon --full`: 136s → 88s at 3 workers (~1.5x) with no extra peak memory; 5 workers only shaved another ~5s while adding rate-limit backoff, so 3 is the default. This parallelizes *within a single run* (safe: one pipeline state); it's unrelated to the deliberately-sequential chunk execution above. Per-resource cursors stay correctly scoped under concurrency, and detail fetches *within* one resource stay sequential — both pinned by duckdb tests.

### Staging format & nested data (BigQuery)

When a `BIGQUERY_STAGING_BUCKET` is set, dlt bulk-loads via GCS, and each pipeline picks a staged file format through `PipelineSpec.loader_file_format`:

- `**jsonl`** (default) — right for all our pipelines. For narrow tables it stages smaller and BigQuery loads it faster than parquet, and it's the only format BigQuery can load `json` columns from, so it also yields native BigQuery `JSON` columns for nested data (via `max_table_nesting=0`, e.g. the `pokemon` pipeline).
- `**parquet**` — an opt-in for a **wide numeric** table, where BigQuery's columnar load is ~2× faster. Not usable for `json` columns (BigQuery can't load them from parquet). We have no such pipeline today; the knob is kept for when one appears.

> We benchmarked this (staged loads into BigQuery via GCS): jsonl wins or ties on our narrow/nested data (smaller files, less memory, faster load), and parquet only pulls ahead on wide numeric tables — hence jsonl as the default with parquet as an opt-in.

How much to normalize is a per-pipeline data-modeling choice. dlt has **no native BigQuery `RECORD`/`STRUCT`/`REPEATED` type** — nested data lands one of these ways:

- **Child tables** — fully normalized into flat child tables (dlt default, `max_table_nesting` > 0); loads fine under either staging format.
- `**JSON` column** — jsonl staging; keeps nested payloads as native BigQuery `JSON` (queryable with `JSON_VALUE`/`JSON_QUERY`). This is what the `pokemon` pipeline does.
- **Native nested fields** (`RECORD`/`REPEATED`) — only for **Arrow-backed** sources via parquet + `autodetect_schema`; **not** available for Python-dict sources like our REST pipelines (they degrade to `STRING`).

We use **jsonl → native `JSON`** for nested-heavy pipelines. First-class native nesting for dict sources is a dlt roadmap item, not yet supported — see the [BigQuery destination docs](https://dlthub.com/docs/dlt-ecosystem/destinations/bigquery) and dlt issues [#1592](https://github.com/dlt-hub/dlt/issues/1592) / [#4042](https://github.com/dlt-hub/dlt/issues/4042).

## 🔌 Interfaces

The same registry-backed pipeline runner is exposed three ways, deliberately, to demo different GCP execution patterns for the same workload:

- **API → Cloud Run Service** — a [FastAPI](https://fastapi.tiangolo.com) app (`src/dlt_gcp_demo/main_api.py`) deployed as a Cloud Run *service*: request-driven, good for low-latency / on-demand triggers (and, via Cloud Tasks, chunked backfills).
- **CLI → Cloud Run Job** — a [Typer](https://typer.tiangolo.com) command-line app (`src/dlt_gcp_demo/main_cli.py`) deployed as a Cloud Run *job*: fire-and-poll, good for scheduled/batch runs and long backfills.
- **CLI → Cloud Batch** — the *same* CLI, submitted as a [Cloud Batch](https://cloud.google.com/batch) job that runs the container on a Compute Engine VM (`make submit-batch DEPLOY_CONFIG=<file> ARGS="run <pipeline> ..."`). Each submit is a one-off run (provision VM → run → tear down). Higher startup latency (~1–2 min VM boot) but bigger machines, Spot VMs, and no timeout ceiling — the "heavy/long batch" end of the spectrum. Reuses the Cloud Run Job's image (deploy it first).

All three call the same `run_pipeline`, so behavior is identical; they differ only in how they're invoked and deployed. We keep them intentionally — the demo's point is to show one pipeline running across GCP's execution patterns. (A cost/behavior comparison lives in the benchmark notes: short/frequent favors the service, scheduled/batch favors the Cloud Run job, and Cloud Batch trades startup latency for cheap Spot compute on large/long work.)

## 🧹 Teardown

Everything an environment deploys can be removed in one command, so the demo doesn't have to sit
running between sessions:

```bash
make destroy-plan DEPLOY_CONFIG=stage.deploy.env    # read-only preview
make destroy DEPLOY_CONFIG=stage.deploy.env         # plan, then confirm by typing the env name
```

It removes the Cloud Tasks queue, Cloud Run service and job, Cloud Batch jobs, BigQuery datasets,
GCS staging bucket, and the buildpack images for that environment. Every resource is probed first,
so the plan lists only what actually exists and re-running is safe.

Two deliberate constraints:

- Dataset names come from the pipeline **registry**, never a `*_<env>` glob, because a glob would
  also match datasets owned by other services in the same project. If the registry can't be read the
  script aborts rather than guessing.
- The runtime **service account is shared** across environments, so it isn't touched by default.
  Pass `ARGS=--delete-service-account` on the last environment you tear down; it's skipped
  automatically while another environment still has live resources using it. Its IAM bindings are
  revoked before deletion so no `deleted:serviceAccount:` entries are left behind in policies.

Out of scope, since none of it is created by this repo: the GCP project, the Secret Manager secrets,
and the separate demo-data-api services.

## 📁 Project Structure

```
dlt-gcp-demo/
├── deploy_configs/          # Per-environment deploy settings
│   ├── stage.deploy.env
│   ├── prod.deploy.env
│   └── cloud_batch_job.template.json
├── scripts/                 # Deploy / operate / teardown (invoked via make)
│   ├── deploy_cloud_run.sh
│   ├── deploy_cloud_run_job.sh
│   ├── execute_cloud_run_job.sh
│   ├── submit_cloud_batch_job.sh
│   ├── invoke_cloud_run.sh
│   ├── create_cloud_tasks_queue.sh
│   ├── create_staging_bucket.sh
│   ├── destroy_gcp_resources.sh
│   ├── benchmark/           # cost/latency comparison across the three targets
│   └── shopify/             # test-data generators for the Shopify dev store
├── src/dlt_gcp_demo/
│   ├── __init__.py
│   ├── main_api.py          # FastAPI entrypoint
│   ├── api/
│   │   └── pipelines.py     # list/run pipeline endpoints
│   ├── main_cli.py          # Typer CLI entrypoint
│   ├── cli/
│   │   └── commands.py      # run / list-pipelines / show
│   ├── dlt/                 # pipelines + shared runner
│   │   ├── base.py          # PipelineSpec, windows, incremental_rows, destination/staging
│   │   ├── registry.py      # REGISTRY + run_pipeline
│   │   ├── http_client.py   # shared HTTP retry/backoff/rate-limit policy
│   │   ├── pokemon.py
│   │   ├── weather.py       # weather_forecast + weather_history
│   │   ├── shopify.py
│   │   ├── spotify.py       # spotify_genre_charts
│   │   ├── demo_api.py      # GCP→GCP ingestion + flaky/limited stress tests
│   │   └── marketstack.py   # stocks + tickers
│   ├── app/                 # reserved for application models/logic
│   ├── utils/               # GCP auth, Secret Manager, run lock, caching helpers
│   └── config/              # App and environment config
│       ├── app_config.py
│       ├── gcp_env.py
│       ├── logging_config.py
│       └── app_configs/
│           ├── local.env
│           ├── stage.env
│           └── prod.env
├── docs/source_api_specs/   # vendored upstream API specs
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

`.env` files are useful for specifying service and deployment configuration. Having a set of files makes it easy to see and change values across environments - like certain constants, deployment settings, etc. Exactly the kind of thing we want to be version-tracked and reviewable in PRs.

Any secrets needed should be managed via a secret manager (e.g., GCP Secret Manager) and fetched at runtime, rather than stored in static configuration files. Instead of specifying an API key or database password in a `.env` file, specify the secret's URI, ID, or resource path so it can be securely fetched at runtime. If secrets in a local file are needed, a gitignored file like `secrets.env` or `secrets.prod.env` could be added.

**This project implements that pattern** (rather than dlt's usual toml/env-var secrets):

- `utils/gcp_secrets.get_secret(secret_id)` reads a secret from **GCP Secret Manager** at runtime, using the same identity as BigQuery — impersonating `BIGQUERY_SERVICE_ACCOUNT` locally, ADC / Workload Identity when deployed (the service account needs `roles/secretmanager.secretAccessor`).
- Config holds only the secret **id**, not the value — e.g. `MARKETSTACK_API_KEY_SECRET="marketstack-api-key"`. The `stocks` / `tickers` pipelines resolve the Marketstack API key this way inside the source, so the key never touches a file.
- Shopify and Spotify go a step further: the stored secrets are OAuth **client id/secret** pairs, exchanged at runtime for short-lived access tokens (`utils/shopify_auth.py`, `utils/spotify_auth.py`) that are cached in-process and never persisted.

Because of this, the `.env` files in this repo are safe to publish: they contain project ids, bucket
names, service URLs, and secret *ids*, but no credentials.

---

Generated with [gcp-pytemplate](https://github.com/jasonlopez01/gcp-pytemplate).

