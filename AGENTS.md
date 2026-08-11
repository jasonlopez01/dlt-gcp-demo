# DLT GCP Demo — Agent Guide

## Commands

Use `make` for all core operations. Run `make help` to list everything available.

| Command | Description |
|---|---|
| `make setup` | Install dependencies |
| `make install` | Install CLI globally as editable (source changes apply immediately) |
| `make lint` | Lint and autoformat (ruff) |
| `make test` | Run tests |
| `make start-api` | Start FastAPI locally on port 8080 |
| `make deploy_gcr DEPLOY_CONFIG=<file>` | Deploy to Cloud Run |
| `make deploy_gcrj DEPLOY_CONFIG=<file>` | Deploy as Cloud Run Job |
| `make execute-job DEPLOY_CONFIG=<file> [ARGS="..."]` | Execute an existing Cloud Run Job |
| `make submit-batch DEPLOY_CONFIG=<file> ARGS="..."` | Submit a one-off Cloud Batch run of the CLI |
| `make invoke-api DEPLOY_CONFIG=<file> ARGS="..."` | Call the deployed IAM-gated Cloud Run API |
| `make create-tasks-queue DEPLOY_CONFIG=<file>` | Create/update the Cloud Tasks backfill queue |
| `make create-staging-bucket DEPLOY_CONFIG=<file>` | Create/update the GCS staging bucket |
| `make destroy-plan DEPLOY_CONFIG=<file>` | Preview a teardown, read-only |
| `make destroy DEPLOY_CONFIG=<file> [ARGS=--delete-service-account]` | Tear down an environment's GCP resources |

Do not invoke `uv`, `ruff`, `pytest`, or `uvicorn` directly — use the make targets above.

### Running the CLI locally

```bash
APP_CONFIG_FILE=local.env uv run dlt-gcp-demo <command>
APP_CONFIG_FILE=local.env uv run dlt-gcp-demo --help
APP_CONFIG_FILE=local.env uv run dlt-gcp-demo list-pipelines      # registered pipelines
APP_CONFIG_FILE=local.env uv run dlt-gcp-demo run pokemon [--row-limit N | --full]
APP_CONFIG_FILE=local.env uv run dlt-gcp-demo show pokemon        # dlt dashboard
```

## Configuration

Runtime config is loaded from `config/app_configs/` via the `APP_CONFIG_FILE` env var. The `make start-api` target defaults to `local.env`. Set it explicitly when needed:

```bash
APP_CONFIG_FILE=stage.env make start-api
```

## Project Layout

- `src/dlt_gcp_demo/` — application source
  - `main_api.py` — FastAPI entrypoint
  - `api/` — routes and router
  - `main_cli.py` — Typer CLI entrypoint
  - `cli/` — commands
  - `app/` — shared business logic
  - `dlt/` — pipeline modules plus the shared runner (`base.py`, `registry.py`, `http_client.py`)
  - `utils/` — GCP auth, Secret Manager, run lock, Cloud Tasks, caching
  - `config/` — app config, logging config, GCP env detection
- `deploy_configs/` — per-environment deploy settings (`stage`, `prod`)
- `scripts/` — deploy/operate/teardown shell scripts (invoked via make), plus `benchmark/` and `shopify/` helpers
- `tests/` — `unit/` (incl. end-to-end duckdb runs) and `integration/`
- `docs/source_api_specs/` — vendored upstream API specs

## Key Rules

**dlt pipelines.** Each pipeline module in `src/dlt_gcp_demo/dlt/` declares a `PipelineSpec`; they're collected in `registry.py` and run/inspected by their short name via the CLI (`dlt-gcp-demo run <name>`, `show <name>`), which owns the shared orchestration (run lock, retries, row caps via `add_limit`, audit table, post-load validation). Add a pipeline by defining a spec and registering it, no per-pipeline entrypoint needed. The dlt `pipeline_name` in the spec (e.g. `rest_api_pokemon`) is internal: it names the duckdb file + local state dir; CLI users only ever use the short name.

**Pipeline source conventions.** All HTTP calls go through `dlt/http_client.request_json` (shared retry/backoff/429 policy); sources only write their pagination shape. Incremental resources wrap a `fetch(start, end)` generator in `base.incremental_rows`, which owns the cursor lifecycle (state key, lookback, backfill windows, row-cap-safe commits); do not hand-roll cursor state. Backfill windows are inclusive date ranges (whole days). Sources never take a `row_limit` parameter; the runner applies caps with `source.add_limit`. Validation is post-load only: `PipelineSpec.validate_fn(pipeline, row_counts)` raises on failure.

**Backfills.** `run <name> --start/--end` loads one window in a single run; `backfill <name> --start/--end [--chunk-days N]` splits it into sequential sub-windows via `base.chunk_window` + `registry.run_backfill` (chunk size from `PipelineSpec.backfill_chunk_days`, overridable). Chunks run one at a time on purpose: parallel same-pipeline runs corrupt dlt's shared state (why `pipeline_run_lock` exists), so distribution is a gated follow-up. The API's `POST /backfills` fans chunks out over Cloud Tasks (concurrency=1) so no long HTTP connection is held; it's 503 until `CLOUD_TASKS_QUEUE` is configured (`make create-tasks-queue`).

**Intra-run parallelism.** A source's independent resources extract concurrently within one run. It's a central policy, not per-resource: `PipelineSpec.parallelize` (default True) drives `source.parallelize()` in `registry._build_source`, with the pool sized by `PIPELINE_EXTRACT_WORKERS` (default 3, applied via `dlt.config`). Don't put `parallelized=True` on individual resources; set `parallelize=False` on the spec to opt a pipeline out (shared strict rate limit). Orthogonal to backfill chunking — single-run, single-state, so it doesn't touch the concurrency-safety the run lock guards. Cursors stay per-resource-scoped under concurrency (pinned by `tests/unit/test_runner_e2e.py`).

**Teardown.** `scripts/destroy_gcp_resources.sh` (via `make destroy`) is the inverse of the deploy
and `create-*` targets. Two invariants when touching it: BigQuery dataset names must come from the
pipeline registry, never a `*_<env>` glob (the project holds datasets owned by other services that a
glob would match, so the script aborts if the registry can't be read); and the runtime service
account is shared across environments, so it stays opt-in behind `--delete-service-account` and is
skipped while another env still has live resources. Anything new that a deploy or `create-*` target
provisions should gain a matching probe, plan line, and delete step.

**Keep documentation in sync.** When making changes that affect functionality or interfaces (API request/responses, CLI flags, MCP tools, Python version support, make targets, project layout), update `README.md` and `AGENTS.md` to match. The Prerequisites, Usage, and Development sections of `README.md` and the Commands table in `AGENTS.md` are the primary places to check.


## Coding Standards

**Use Pydantic for data modeling.** Prefer `pydantic.BaseModel` over native `@dataclass` for any structured data (config objects, request/response shapes, context models). Use `model_validator` and `field_validator` for validation logic rather than `__post_init__`. Pydantic models are the single source of truth for schema, validation, and serialization.

**Use modern Python type hints.** The project requires Python 3.13+ (`requires-python` in
`pyproject.toml`); use at least 3.10-era syntax throughout:
- Built-in generics: `list[str]`, `dict[str, int]`, `tuple[str, ...]` — not `List`, `Dict`, `Tuple` from `typing`
- Union shorthand: `str | None` — not `Optional[str]` or `Union[str, None]`
- `typing.Any`, `typing.Literal`, `typing.TypeVar`, `typing.Protocol` are still fine where needed
- Annotate all function signatures (parameters and return types); omit only where the type is genuinely unknowable

**Write pytest-style tests.** Use plain functions (`def test_*`) and `assert` statements — no `unittest.TestCase`. Fixtures go in `conftest.py`. Parametrize with `@pytest.mark.parametrize` rather than looping inside a test. Use `tmp_path` for filesystem fixtures. Avoid mocking internals; test at the public API surface.

## SQL Conventions

**Use fully qualified resource paths.** Always reference tables with their full path — no bare table names:
- BigQuery: `project.dataset.table`
- Other databases: `database.schema.table`

**Use lowercase keywords.** Write all SQL keywords in lowercase: `select`, `from`, `where`, `join`, `group by`, `order by`, etc.

**Use single spaces around aliases.** No alignment padding — exactly one space on each side of `as`:
```sql
-- correct
select
    order_id as id,
    customer_name as name
from project.dataset.orders

-- wrong
select
    order_id     as id,
    customer_name as name
from project.dataset.orders
```

**Use trailing commas.** Place commas at the end of each item in a select list, not the beginning.

**Indent with 4 spaces.** Indent column lists and `on` clauses 4 spaces relative to their clause keyword.


## Writing Style

**Avoid AI tells.** Comments, docs, commit messages, and PR descriptions should read like they were written by a developer, not generated. Specific patterns to avoid:

- No em-dashes (`—`). Use a comma, semicolon, colon, or rewrite the sentence.
- No filler openers: "Certainly", "Sure", "Of course", "Absolutely", "Great", "Happy to help".
- No over-explanation of obvious things. If the code is clear, don't restate it in a comment.
- No "This commit..." or "This PR..." prefix in commit/PR titles. Start with the verb: "Add", "Fix", "Remove", "Update".
- No closing affirmations: "Let me know if you have questions", "Hope this helps", "Feel free to reach out".
- Prefer plain words over formal ones: "use" not "utilize", "show" not "demonstrate", "check" not "verify" when the meaning is the same.