# dlt vs. a purpose-built framework: analysis and recommendation

> **Status (2026-07-10):** Option B implemented. Decisions taken: keep both CLI and API
> interfaces for now; drop in-process `isolate_resources` (isolation moved to the orchestrator
> via `--resource`); drop the pre-load gate (post-load validation only); keep the
> `loader_file_format` knob pending a parquet-vs-jsonl speed/cost comparison (TODO in README).
> Shipped: `incremental_rows` shared loop, `http_client` shared retry policy, per-pipeline run
> lock, `add_limit` row caps, inclusive-date windows, imperative pokemon rewrite, e2e duckdb
> tests, dlt pinned `~=1.27.2` (1.27.0/1 yanked for an incremental-merge data-loss bug).
>
> **Update (2026-07-13):** `http_client` reimplemented over dlt's retrying requests Client
> (`dlt.sources.helpers.requests.Client`) instead of a hand-rolled loop: gains pooled sessions,
> HTTP-date Retry-After parsing, capped waits, and body-level retry predicates (Shopify's
> THROTTLED loop collapsed into one). `request_json` remains the only code touching dlt's HTTP
> client, keeping the engine-swap cost at one file. Trade-off accepted: 429 retries now share
> the max_attempts budget with 5xx (raise per-call `max_attempts` for throttle-heavy APIs).

**Question:** we set out to build a demo + reusable framework for API ingestion into BigQuery with
GCS staging, optional validations, full-refresh and incremental modes, pagination, transient-error
retries, and backfills. dlt looked right, but each pipeline now feels non-standard and complicated.
Should we replace dlt with our own purpose-built framework?

**Short answer:** not yet. Most of the day-to-day pain is in a layer we own (each source module
re-implements the same incremental loop by hand), not in dlt itself. dlt is quietly doing the
hardest, least-fun 70% of the job: schema inference and evolution, merge/upsert generation, GCS
staging + BigQuery load jobs, transactional cursor state, and load lineage. The right move is to
build the thin, standard connector layer we're missing *on top of* dlt. That layer is exactly what
a custom framework would need anyway, so it's no-regret work: if dlt still fights us afterward, the
engine behind that interface can be swapped with a contained blast radius.

---

## 1. What dlt is actually providing today

An honest inventory of what we'd have to rebuild if we dropped it:

| Capability | Who provides it | Rebuild difficulty |
|---|---|---|
| Dict rows -> typed BQ columns, schema inference + evolution | dlt | **Hard.** Type coercion edge cases are endless; this is person-months to get right. |
| `merge` write disposition (staging table + generated MERGE on PK) | dlt | Medium. Tractable if we standardize on "temp table + MERGE on declared PK". |
| GCS staging + BQ load jobs (parquet/jsonl file writing, job polling, retry) | dlt | Medium. |
| Per-resource cursor state persisted *atomically with the load* in the destination | dlt | **Hard to get right.** The atomicity (cursor never advances past a failed load) is the part people botch. |
| Atomic load packages, `load_id` lineage, `_dlt_loads` audit trail | dlt | Medium. |
| `refresh` modes, pending-package management | dlt | Low-medium. |
| Local DuckDB parity + `dlt show` dashboard | dlt | We'd lose this; local dev regresses to hitting real BQ. |
| Nested dict -> child tables or JSON columns | dlt | Medium; only pokemon really uses it. |
| Pagination, per-request retry/backoff, Retry-After handling | **us, hand-rolled** (dlt's RESTClient exists but is unused) | n/a |
| Incremental cursor + lookback + backfill windows | **us, hand-rolled** in every source | n/a |
| Pre-load count gates, per-resource isolation, run-level retry taxonomy | **us**, partly against dlt's grain | n/a |

The striking pattern: the pipelines have drifted toward hand-written extraction, manual `clean()`
flattening, and manual cursor state. We use dlt mostly as a *load engine* (state + staging + merge +
schema), and barely as an *extraction framework*. That's why it feels like fighting: we adopted the
part of dlt with the steepest opinions (pipeline lifecycle) while ignoring the part designed to
remove boilerplate (RESTClient, `dlt.sources.incremental`, `add_limit`).

## 2. Where the friction is real (dlt's fault) vs. self-inflicted (ours)

### Genuine dlt friction

1. **Pre-load validation gate.** dlt has no hook between normalize and load. `_run_with_gate`
   (registry.py) decomposes `extract -> normalize -> load`, reads `last_trace.last_normalize_info`,
   and manages `drop_pending_packages()` manually. It works, but it rides on internals and ordering
   quirks (the row counts must be read before the audit run overwrites the trace). Brittle across
   dlt upgrades.
2. **Retry taxonomy.** dlt wraps resource errors so a `TerminalException` nests several levels deep;
   its own `retry_load` helper checks one level, so we walk the whole `__cause__`/`__context__`
   chain ourselves (`_is_retryable`). A dlt upgrade that changes wrapping silently changes our
   retry behavior.
3. **Incremental semantics mismatch.** `dlt.sources.incremental` filters rows at the boundary,
   which defeats a lookback re-merge, so every incremental source tracks cursors manually via
   `resource_state()`. (Note: newer dlt versions have a `lag` / attribution-window argument on
   `incremental` that exists for exactly this; worth a spike before ruling it out.) Explicit
   backfill windows and row_limit-safe cursor updates pushed us further into manual state.
4. **Per-resource isolation.** dlt loads a source as one package; isolating resources means a
   manual loop that rebuilds the source per resource and aggregates failures (`isolate_resources`).
5. **BigQuery nested types.** No native RECORD/STRUCT for dict sources, so nested pipelines need
   `max_table_nesting=0` + jsonl staging, and the `loader_file_format` knob exists per pipeline.
   The audit table always stages jsonl. Genuine dlt limitation (their issues #1592/#4042).
6. **The declarative `rest_api` helper didn't survive contact.** Only pokemon uses it, and even
   there it needed paginator overrides, an unmaterialized list/detail resolve pattern, and a
   single-page paginator swap to implement row_limit. Every other API (columnar responses, GraphQL,
   POST bodies, 429 handling) fell back to imperative code. The declarative layer is not where our
   standardization will come from.

### Self-inflicted complexity (would follow us into any framework)

1. **Four copies of the same incremental loop.** `demo_api._incremental`,
   `weather.weather_history_daily`, `marketstack._incremental_by_date`, and
   `shopify._load_connection` each re-implement: read cursor -> `resolve_load_window` -> paginate ->
   yield -> track max cursor -> handle row_limit early-return -> write cursor. Same shape, four
   dialects. This is the single biggest reason new pipelines feel non-standard, and it's our layer,
   not dlt's.
2. **Cross-cutting params threaded by hand.** Every resource signature is
   `(row_limit, lookback_days, window)`, and every spec has a
   `source=lambda p: ..._source(row_limit=p.row_limit, lookback_days=<spec>.lookback_days, window=p.window)`
   self-referencing lambda. Pure boilerplate.
3. **Three different retry styles at the HTTP layer.** tenacity in demo_api, a manual throttle loop
   in shopify, a manual 429 loop in `_fetch_limited`, and *no* per-request retry in weather or
   marketstack (a blip mid-extract there re-extracts the whole batch via the run-level retry).
   dlt's RESTClient (paginators + backoff + Retry-After) would standardize this and we never
   adopted it.
4. **Two source idioms** (declarative pokemon vs. imperative everything else) means two things to
   learn and no single "how we write a pipeline" story.
5. **The exact-count pre-load gate as a concept.** It's the requirement that forces the deepest
   dlt surgery, and it's unusual: with idempotent merge loads and staged data, post-load validation
   (which dlt supports cleanly) covers most real-world needs. We pay the framework's biggest
   complexity bill for its rarest feature.

## 3. Option analysis

### Option A: stay on dlt as-is

Zero migration cost, but the per-pipeline drift continues: pipeline #10 will be another dialect of
the same loop, onboarding stays hard, and the gate/isolation code keeps its exposure to dlt
internals. Not recommended.

### Option B: keep dlt as the engine, build the standard connector layer (recommended)

Refactor so a pipeline author writes only what is actually unique to their source:

```python
# what a new pipeline should look like (sketch)
class OrdersConnector(IncrementalConnector):
    cursor_field = "updated_at"
    primary_key = "id"
    def fetch(self, window: LoadWindow, client: RestClient) -> Iterator[dict]:
        yield from client.paginate("/orders", params={"updated_since": window.start.isoformat()})
```

One shared helper owns the loop (cursor read, `resolve_load_window`, max-cursor tracking,
row_limit, state write). One shared HTTP client owns pagination + retry/backoff/Retry-After
(dlt's RESTClient, or a ~100-line requests wrapper). `PipelineSpec` stays as the registry surface.

**Pros:** deletes the 4x duplication and signature threading; new pipelines become ~30 lines of
genuinely source-specific code; keeps everything dlt does well (state, merge, staging, schema,
lineage, local duckdb); no migration of state or tables; and, critically, this connector interface
is the same one a custom framework would need, so nothing is thrown away if we swap engines later.

**Cons:** the gate and retry-taxonomy code still touch dlt internals (mitigable: pin dlt, add a
smoke test around the internals used); BQ native STRUCT still unavailable for dict sources; we're
still learning dlt's opinions.

### Option C: purpose-built framework (reduced spec)

To be viable it must be a *reduced* spec, and the reduction is actually coherent: our sources
already flatten rows manually in `clean()` functions, so requiring **explicit per-table schemas**
(pydantic models -> BQ schema) instead of inference is nearly free and many teams prefer it as a
contract. The design that's tractable:

- Connector protocol: `fetch(window) -> Iterator[dict]`, declared PK, cursor field, disposition.
- Writer: pyarrow parquet (or jsonl) to GCS under `gs://bucket/{pipeline}/{run_id}/`.
- Loader: BQ load job into a temp table, then `MERGE` on PK / `WRITE_TRUNCATE` for full refresh,
  wrapped in a BQ multi-statement transaction **together with the cursor-state update** (a small
  `pipeline_state` table). Getting this atomicity right is the make-or-break detail.
- Run ledger table for lineage (replaces `_dlt_loads` / `_load_info`).

Roughly 1.5-3k LOC and a few focused weeks for a first version.

**Pros:** pre-load gates become trivial (data sits in GCS before the load; validate the files);
per-resource isolation is the natural unit (one resource = one load); retry policy is fully ours;
backfill windows are first-class instead of threaded; one idiom; explicit schemas give native
RECORD/STRUCT if wanted; no black-box internals; the demo story "here's our purpose-built GCP
ingestion framework" is arguably crisper.

**Cons (the honest ones):**
- We own every bug forever: type coercion, BQ quota/retry edge cases, partial-failure semantics,
  idempotency under crash. The initial build is the cheap part; ownership is the expensive part.
- Lose schema evolution: an upstream API adding a field means a failing run + a schema PR instead
  of an auto-added column. (Defensible as a feature, but it's on-call load.)
- Lose nested-data normalization (child tables), local DuckDB dev loop, and the dashboard.
- Lose community fixes and future destinations for free.
- Migration: existing `_dlt_*` state and tables need cutover; incremental cursors must be ported.
- Sequencing risk: we'd be building the engine and the connector standard at the same time. If the
  connector layer (Option B) isn't built first, the custom framework inherits today's drift.

### Recommendation

**Do Option B now; treat Option C as a contingent follow-up, not a rewrite.** The decision
"dlt vs. custom" is being made with the wrong evidence today, because most of the felt pain comes
from the missing connector layer. Build that layer, simplify the feature set (below), run 2-3 more
pipelines through it, and then re-ask the question. If the remaining dlt friction (gate internals,
exception taxonomy, BQ nesting) still hurts, swap the engine behind the connector interface; the
sources, registry, CLI, and API don't change. That makes Option C reversible-in and cheap to
trigger, instead of a bet.

## 4. Potential issues in the current code

1. **Incremental-loop duplication (4 sources)**, detailed above; the top maintenance risk.
2. **Gate machinery rides on dlt internals**: `drop_pending_packages`, `last_trace` read ordering,
   extract/normalize/load decomposition (registry.py `_run_with_gate`). A dlt upgrade can break it
   quietly; there's no test pinning those behaviors.
3. **Retry classification depends on dlt's exception wrapping** (registry.py `_is_retryable`);
   also silent behavior drift risk on upgrade.
4. **Offset pagination + `updated_since` in demo_api can skip rows** when data mutates between
   pages (rows shift across page boundaries). Merge-on-id hides duplicates but not skips; the
   lookback window is the only safety net.
5. **No concurrency guard** (the SEAM comment in registry.py): overlapping runs of the same
   pipeline (scheduler overlap, Cloud Run Job retry) can race dlt state. Real risk once scheduled.
6. **Inconsistent per-request retry coverage**: weather and marketstack have none, so one transient
   blip re-extracts the entire batch at the run level; fine at demo scale, costly at real scale.
7. **Day-grain vs. hour-grain end-exclusivity trap** is documented in three separate places (CLI
   help, API docstring, LoadWindow docstring); complexity is leaking to users.
8. **Synchronous pipeline runs over HTTP** (api/pipelines.py): 60-min cap, and a client retry
   double-runs a pipeline. Intentional for the Jobs-vs-service cost comparison, but a footgun to
   keep long-term.
9. **`row_limit` semantics differ per source** (pokemon fetches a single page; others early-return
   mid-stream), so capped runs aren't comparable across pipelines, and capped runs skip validation
   by design (warned in prod, but easy to miss).
10. **pokemon validation races the API** (count fetched separately from the load, noted in code)
    and the full list/detail pattern makes thousands of requests per run under full replace.
11. **Post-load audit/validation writes can fail a run after a successful data load**
    (`_load_audit`, `_load_validation` via `pipeline.run`), conflating "data landed" with
    "bookkeeping failed" in run status.
12. **Test gap**: window math and registry/CLI/API surfaces are tested, but there's no end-to-end
    DuckDB test of the semantics that matter most (merge idempotency, lookback re-merge, cursor
    persistence across runs, gate rejection actually dropping the package).

## 5. Improvements (keeping dlt)

1. Extract the shared incremental loop into one helper in `base.py` (cursor read, window resolve,
   max-cursor tracking, row_limit-safe state write); sources supply only a `fetch_pages(window)`.
2. Adopt one HTTP client with uniform retry/backoff/Retry-After and pagination (dlt's RESTClient,
   or a small shared wrapper) and delete the three bespoke retry styles.
3. Spike `dlt.sources.incremental(lag=...)` on one pipeline to check whether manual cursor state is
   still necessary on current dlt.
4. Replace `row_limit` threading with `resource.add_limit(n)` where cursor-write-on-early-return
   isn't needed (the helper from #1 covers the rest).
5. Add a concurrency guard (GCS lock object or a `pipeline_runs` check) before scheduling anything.
6. Add one end-to-end DuckDB test per load strategy (replace / append / merge+lookback / gate
   rejection / isolated-resource partial failure); they're fast and would pin the dlt internals
   we depend on.
7. Pin dlt to a tested minor version; upgrade deliberately with the e2e tests as the gate.
8. Decide the Jobs-vs-service experiment and delete the losing interface.

## 6. Simplifications (accepting functionality trade-offs)

1. **Drop the pre-load gate; keep post-load validation only.** Deletes `_run_with_gate`'s
   decomposition, the most dlt-fighting code in the repo. Trade-off: a bad batch lands before
   validation flags it. With idempotent merge loads and full-replace tables this is usually
   recoverable by re-run; the flaky/limited stress pipelines would assert post-load instead.
2. **Drop in-process `isolate_resources`; isolate at the orchestrator.** One scheduled run per
   pipeline (or per resource for the few that need it) via Cloud Scheduler/Workflows + `--resource`.
   Deletes the isolation loop and its failure-aggregation semantics. Trade-off: more scheduled
   entities, slightly more BQ load jobs.
3. **Standardize on the imperative idiom; rewrite pokemon off `rest_api`.** One way to write a
   pipeline. Trade-off: lose the declarative config style that dlt markets, which we've already
   outgrown everywhere else.
4. **Collapse the day/hour grain distinction**: make windows inclusive date ranges everywhere and
   let hour-precision sources treat a date as its full day. Trade-off: no sub-day backfill
   targeting (rarely needed). Deletes the exclusivity trap and its three doc callouts.
5. **Standardize staging on jsonl** and delete the `loader_file_format` knob. Trade-off: larger
   staged files and slower loads than parquet on big flat tables. (Alternative: keep parquet as
   the only format and require flat schemas, pushing nested payloads to explicit JSON-string
   columns.)
6. **Trim `PipelineSpec`**: after 1-5, `gate_fn`, `isolate_resources`, and `loader_file_format`
   go away, leaving name/description/source/disposition/grain/lookback. The spec becomes readable
   at a glance, which is the standardization the framework was missing.
