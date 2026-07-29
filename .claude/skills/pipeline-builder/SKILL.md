---
name: pipeline-builder
description: Scaffold a new dlt pipeline for this repo from an API description — the source module (PipelineSpec), its registry entry, and tests, following the project's incremental/reference/append conventions. Use when the user wants to add/ingest a new API, endpoint, or data source into the dlt-gcp-demo pipelines.
---

# Pipeline builder

Scaffold a new dlt pipeline that fits this repo's conventions: a source module under
`src/dlt_gcp_demo/dlt/`, a one-line registration in `registry.py`, and a test under `tests/unit/`.
The CLI/API discover pipelines by their registry name automatically — there is **no per-pipeline
entrypoint** and the shared runner (`registry.run_pipeline`) already owns the run lock, retries,
row caps, audit table, staging, parallelism, and post-load validation. Your job is only to write
the *source* (its pagination + row shape) and its `PipelineSpec`.

The `*.py.template` files in `templates/` are starting points (that extension keeps them out of
ruff/pytest — they hold `<name>`/`<table>` placeholders and aren't valid Python until filled in).
The **source of truth is the live code** — before
finalizing, read the closest existing exemplar and match it (imports, helper factoring, docstring
style, comment density):

- **Incremental** (cursor + backfill): `src/dlt_gcp_demo/dlt/weather.py` (`weather_history`), `marketstack.py` (`stocks`)
- **Reference / full-replace**: `src/dlt_gcp_demo/dlt/marketstack.py` (`tickers`)
- **Append snapshot**: `src/dlt_gcp_demo/dlt/weather.py` (`weather_forecast`)
- **Auth / secrets**: `marketstack.py` (`_access_key`), **GraphQL / throttle**: `shopify.py`
- Shared pieces: `dlt/base.py` (`PipelineSpec`, `incremental_rows`, `LoadWindow`), `dlt/http_client.py` (`request_json`)
- The conventions in prose: `AGENTS.md` → "Pipeline source conventions", "Backfills", "Intra-run parallelism"

## Step 1 — Gather the API facts

Ask the user (or read their API description) for whatever you can't infer:

- **Base URL + endpoint(s)** and the **shape of a response** (a sample JSON body is ideal).
- **Auth**: none, an API key, or OAuth? If a key/secret, it goes through GCP Secret Manager (Step 4b).
- **Pagination**: none, offset/limit, cursor/next-token, or page number? (See `marketstack._fetch_paginated`.)
- **Is the data time-series / does it change after publication?** → drives the archetype (Step 2).
- The **natural key** for a row and, if incremental, the **cursor field** (a date or ISO timestamp).

If the user gives only an API name, do a quick check of the public docs for these, then confirm the
key/cursor/pagination choices with them before writing code — those are hard to change later.

## Step 2 — Pick the archetype

| Archetype | When | write_disposition | Spec settings | Exemplar |
|---|---|---|---|---|
| **Incremental** | time-series that is backfillable and/or gets revised (EOD prices, archive weather, "updated_since" feeds) | `merge`, `primary_key=(…)` | `incremental=True`, `refresh=None` | `weather_history`, `stocks` |
| **Reference** | small catalog / lookup that's cheap to fully reload (tickers, metadata) | `replace` | `refresh="drop_resources"` (default) | `tickers` |
| **Append snapshot** | forward-only data you snapshot each run (a forecast, a leaderboard) stamped with an `as_of` | `append` | `refresh=None` | `weather_forecast` |

A source can mix resources of different archetypes (marketstack has both incremental `stocks` and
reference `tickers` in one module, as **two** specs). One `PipelineSpec` per runnable name.

## Step 3 — Write the source module

Copy the matching template (`templates/incremental_pipeline.py.template` or
`reference_pipeline.py.template`) to `src/dlt_gcp_demo/dlt/<name>.py` and fill it in.
**Hard rules** (enforced by review — do not violate):

1. **All HTTP goes through `request_json`** from `dlt/http_client.py`. Never `import requests` or
   call an HTTP client directly — the shared seam owns retry/backoff/429. Sources only write their
   pagination shape.
2. **Never hand-roll cursor state.** Incremental resources wrap a `fetch(start_dt, end_dt)`
   generator in `base.incremental_rows`, which owns the cursor lifecycle (state key, lookback,
   window resolution, row-cap-safe commits). `fetch` receives inclusive UTC instants; date-grain
   sources take `.date()`.
3. **Sources never take a `row_limit` parameter.** The runner caps via `source.add_limit`.
4. **Do not put `parallelized=True` on resources.** Parallelism is a central policy
   (`PipelineSpec.parallelize`, default on). Set `parallelize=False` on the spec only if the
   resources share a strict rate-limit bucket.
5. **Factor row-cleaning into pure functions** (`_clean_x(record) -> dict`, like `marketstack._clean_eod`)
   so they're unit-testable without a dlt run context. Keep rows **flat scalar** dicts unless the
   API is genuinely nested (then note it — nested → json columns → jsonl staging only; see rule 8).
6. **Backfill windows are inclusive whole-day date ranges.** Use `LoadWindow`; end may be `None`
   (source fills its natural end).
7. **Validation is post-load only** via `PipelineSpec.validate_fn(pipeline, row_counts)` (optional;
   raises on failure, skipped under a row cap). Add one if there's a cheap invariant worth pinning.
8. **`loader_file_format` defaults to `jsonl`** and is correct for almost everything. Only set
   `parquet` for a WIDE purely-numeric/scalar table (measured ~2x faster columnar load) — and never
   for nested/json data (BigQuery can't load json columns from parquet).

Naming: `name=` is the short registry name (also the dataset prefix, env-suffixed at runtime).
`pipeline_name`/`db_name` are internal (the duckdb file + local state dir) — users only ever see
the short name.

## Step 4 — Register it (and config, if needed)

**4a. Registry** (`src/dlt_gcp_demo/dlt/registry.py`): add the import and list the spec(s) in
`REGISTRY`. This is the only wiring step.

```python
from dlt_gcp_demo.dlt.<name> import <name>_pipeline          # add near the other imports
# ...
REGISTRY = { spec.name: spec for spec in [ ..., <name>_pipeline ] }   # add to the list
```

**4b. If the API needs a key/secret**: don't read the key from config — store the Secret Manager
secret **id** in config and resolve the value at runtime with `get_secret`.
- Add a field to `src/dlt_gcp_demo/config/app_config.py` (mirror `MARKETSTACK_API_KEY_SECRET`:
  `str | None = Field(default=None, description="GCP Secret Manager secret id holding …")`).
- Add the secret id to `src/dlt_gcp_demo/config/app_configs/{local,stage,prod}.env` as needed.
- The secret itself must exist in Secret Manager and the runtime SA needs `secretmanager.secretAccessor`
  — flag this to the user as a one-time infra step; don't assume it's done. Confirm the exact secret
  ids with them (they may not match your guess).

Two auth shapes, pick by the API:
- **Static key / simple header** — resolve inline in the source (see `marketstack._access_key`:
  reads `get_secret(APP_CONFIG.X_SECRET)`, raises `TerminalValueError` — non-retryable — when unset).
- **OAuth token exchange** (client-credentials → short-lived bearer token) — put it in its **own**
  `src/dlt_gcp_demo/utils/<name>_auth.py`, not inline. Mirror `utils/shopify_auth.py` /
  `utils/spotify_auth.py`: a `get_*_token()` decorated with `@timed_lru_cache(seconds=…)` (well
  under the token's TTL) that exchanges two secrets (client id + secret) for a token. The source
  just calls it to build the `Authorization` header.

## Step 5 — Write the test

Copy `templates/test_pipeline.py.template` to `tests/unit/test_<name>.py`. Cover two layers (mirror
`test_shopify.py` for mocked-HTTP style and `test_runner_e2e.py` for the duckdb load):

1. **Pure transforms** — call each `_clean_*` directly on a sample record; assert the flat row
   shape. Fast, no context, no mocking.
2. **One end-to-end load into duckdb with HTTP mocked** — `patch.object(<name>, "request_json", …)`
   to return canned bodies, point `APP_CONFIG.LOCAL_PIPELINES_DIR` at `tmp_path`, run
   `registry.run_pipeline("<name>", RunParams(row_limit=N))`, and assert `row_counts` + the duckdb
   count. For incremental sources, also assert the stored cursor advanced (see the
   `_stored_cursor` helper in `test_runner_e2e.py`) and that a `LoadWindow` is honored.
   - **If the source uses an OAuth token helper (4b), patch that too** — e.g.
     `patch.object(<name>, "get_access_token", return_value="tok")`. It's called to build the auth
     header *before* `request_json`, so mocking only `request_json` still lets it hit Secret Manager
     (no GCP in tests). See `test_spotify.py`.

Don't mock internals; test at the source's public surface + the real runner.

## Step 6 — Verify

Run these (use the make targets / `uv run`, never bare `pytest`/`ruff`):

```bash
make lint
make test
APP_CONFIG_FILE=local.env uv run dlt-gcp-demo list-pipelines          # new name appears
APP_CONFIG_FILE=local.env uv run dlt-gcp-demo run <name> --row-limit 5   # real capped load (duckdb)
```

A capped local run against duckdb is the fastest real confidence check (no GCP needed). Then report
what you scaffolded, any secret/infra step the user still owes, and whether docs need a touch.

## Docs

Adding a pipeline does **not** change the CLI/API surface (it's auto-discovered), so `README.md` /
`AGENTS.md` usually need no change. **Do** update docs if you added a **config key** (new secret →
note it), and keep the module docstring accurate — it's the pipeline's primary documentation.

## Anti-patterns (from `AGENTS.md`, worth repeating)

- Don't adopt `dlt-init-openapi` / `rest_api`-style declarative output — this repo dropped that
  idiom. Mine it for endpoint/pagination *ideas* at most; write the source in the house style.
- Don't add a CLI command or API route for the pipeline. The generic runner already covers it.
- Don't thread new positional args through sources for run-time options — extend `RunParams` if a
  genuinely new run knob is needed (rare).
