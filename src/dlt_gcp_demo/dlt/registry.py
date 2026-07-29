"""Registry of runnable dlt pipelines + the generic by-name runner.

Maps short names to `PipelineSpec`s and runs them: build the dlt pipeline, run the source,
capture row counts, write the run-metadata audit table, run any validation, and assemble the
result. This is the single entrypoint the CLI and API use. To add a pipeline: define a
`PipelineSpec` in its module (see `dlt.base`) and add it to `REGISTRY` below.
"""

import time
from collections.abc import Callable

import dlt
from dlt.common.exceptions import TerminalException
from tenacity import Retrying, retry_if_exception, stop_after_attempt, wait_exponential

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.config.logging_config import get_logger
from dlt_gcp_demo.dlt.base import (
    BackfillResult,
    LoadWindow,
    PipelineRunResult,
    PipelineSpec,
    RunParams,
    chunk_window,
    dataset_name,
    resolve_destination,
    resolve_staging,
    write_audit_rows,
)
from dlt_gcp_demo.dlt.demo_api import (
    demo_api_flaky_pipeline,
    demo_api_limited_pipeline,
    demo_api_pipeline,
)
from dlt_gcp_demo.dlt.marketstack import stocks_pipeline, tickers_pipeline
from dlt_gcp_demo.dlt.pokemon import pokemon_pipeline
from dlt_gcp_demo.dlt.shopify import shopify_pipeline
from dlt_gcp_demo.dlt.spotify import spotify_genre_charts_pipeline
from dlt_gcp_demo.dlt.weather import weather_forecast_pipeline, weather_history_pipeline
from dlt_gcp_demo.utils.run_lock import ConcurrentRunError, pipeline_run_lock

__all__ = [
    "REGISTRY",
    "ConcurrentRunError",
    "NotBackfillableError",
    "UnknownPipelineError",
    "UnknownResourceError",
    "get_spec",
    "list_pipelines",
    "run_backfill",
    "run_pipeline",
]

logger = get_logger(__name__)

RETRY_ATTEMPTS = 3


def _is_retryable(ex: BaseException) -> bool:
    """Retry transient failures on any step, but never terminal ones (bad config, 4xx, schema).

    dlt wraps a resource error in a (non-terminal) ResourceExtractionError, so a `TerminalException`
    ends up nested a couple levels deep; dlt's own `retry_load` only checks one level and would
    retry it. We walk the whole cause/context chain instead.
    """
    cur: BaseException | None = ex
    while cur is not None:
        if isinstance(cur, TerminalException):
            return False
        cur = cur.__cause__ or cur.__context__
    return True


def _retrying() -> Retrying:
    """Tenacity policy shared by the extract and load steps: retry only transient failures."""
    return Retrying(
        stop=stop_after_attempt(RETRY_ATTEMPTS),
        wait=wait_exponential(multiplier=2, min=4, max=60),
        retry=retry_if_exception(_is_retryable),
        reraise=True,
    )


def _run_steps(
    pipeline: dlt.Pipeline,
    build_source: Callable[[], object],
    refresh: str | None,
    loader_file_format: str | None,
) -> tuple[object, dict[str, int]]:
    """Extract + normalize, then load, each retrying transient failures independently.

    The split means a transient destination error retries the load without re-hitting the source
    API. The source is rebuilt each extract attempt because its generators are single-use, and
    each attempt drops any pending package first so the run is hermetic: it loads exactly this
    batch, and a package left by a crashed prior run can't leak in (it gets re-extracted instead
    of resumed, which is fine for idempotent loads). Returns (load_info, row_counts).
    """
    for attempt in _retrying():
        with attempt:
            pipeline.drop_pending_packages()  # start each attempt from a clean slate
            pipeline.extract(build_source(), refresh=refresh, loader_file_format=loader_file_format)
            pipeline.normalize()
    row_counts = _row_counts(pipeline)  # this batch's normalized counts

    for attempt in _retrying():
        with attempt:
            return pipeline.load(), row_counts


def _build_source(spec: PipelineSpec, params: RunParams) -> object:
    """Build the pipeline's source for this run: narrow to `params.resources`, mark it parallel,
    apply the row cap.

    Central parallelism policy: `spec.parallelize` (default True) runs the source's independent
    resources concurrently in a thread pool (sized by PIPELINE_EXTRACT_WORKERS). `.parallelize()`
    only wraps generator-based resources and silently skips the rest, so single-resource sources
    are effectively no-ops. Applied after `with_resources` (so only selected resources parallelize)
    and before `add_limit` (which caps each resource by closing its generator at the cap; incremental
    cursors still commit for the rows actually yielded — see `incremental_rows`).
    """
    source = spec.source(params)
    if params.resources:
        source = source.with_resources(*params.resources)
    if spec.parallelize:
        source = source.parallelize()
    if params.row_limit:
        source = source.add_limit(params.row_limit)
    return source


def _row_counts(pipeline: dlt.Pipeline) -> dict[str, int]:
    """Rows normalized per data table in the most recent run, excluding dlt's internal `_dlt*`
    tables (state/lineage) so validations and results only see real data tables. Must be read
    before the audit run overwrites the trace."""
    counts = pipeline.last_trace.last_normalize_info.row_counts
    return {t: n for t, n in counts.items() if not t.startswith("_dlt")}


def _load_audit(pipeline: dlt.Pipeline, load_info: object, audit_file_format: str | None) -> None:
    """Append the run's LoadInfo to the append-only _load_info audit table (non-fatal)."""
    write_audit_rows(pipeline, [load_info], "_load_info", loader_file_format=audit_file_format)


# Register new pipelines by importing above and adding to list below
REGISTRY: dict[str, PipelineSpec] = {
    spec.name: spec
    for spec in [
        pokemon_pipeline,
        weather_forecast_pipeline,
        weather_history_pipeline,
        stocks_pipeline,
        tickers_pipeline,
        shopify_pipeline,
        spotify_genre_charts_pipeline,
        demo_api_pipeline,
        demo_api_flaky_pipeline,
        demo_api_limited_pipeline,
    ]
}


class UnknownPipelineError(KeyError):
    """Raised when a pipeline name is not in the registry; carries the available names."""

    def __init__(self, name: str, available: list[str] | None = None) -> None:
        self.name = name
        self.available = available or []
        super().__init__(f"Unknown pipeline {name!r}. Available: {self.available}")


class NotBackfillableError(ValueError):
    """Raised when a start/end window is given for a non-incremental (reference/forecast) pipeline."""

    def __init__(self, name: str) -> None:
        self.name = name
        super().__init__(f"Pipeline {name!r} is not backfillable (reference/forecast data); omit --start/--end.")


class UnknownResourceError(ValueError):
    """Raised when a requested resource is not one of the pipeline's resources; carries the options."""

    def __init__(self, name: str, unknown: list[str], available: list[str]) -> None:
        self.name = name
        self.unknown = unknown
        self.available = available
        super().__init__(f"Pipeline {name!r} has no resource(s) {unknown}. Available: {available}")


def list_pipelines() -> list[PipelineSpec]:
    """Return all registered pipelines."""
    return list(REGISTRY.values())


def get_spec(name: str) -> PipelineSpec:
    """Look up a pipeline spec by name. Raises UnknownPipelineError for unknown names."""
    if name not in REGISTRY:
        raise UnknownPipelineError(name, available=sorted(REGISTRY))
    return REGISTRY[name]


def run_pipeline(name: str, params: RunParams = RunParams()) -> PipelineRunResult:
    """Run a registered pipeline by name.

    `params.window` selects the run mode: None = scheduled incremental (cursor-driven), a
    LoadWindow = explicit backfill over that inclusive date range. Raises UnknownPipelineError for
    unknown names, NotBackfillableError when a window is given for a non-incremental pipeline,
    UnknownResourceError for a bad --resource, and ConcurrentRunError when another run of the
    same pipeline holds the run lock.
    """
    spec = get_spec(name)
    if params.window and not spec.incremental:
        raise NotBackfillableError(name)
    if params.resources:
        # Building the source just constructs the resources (no extraction), so it's safe to
        # introspect the available names up front for a friendly error before the load runs.
        available = list(spec.source(params).resources.keys())
        unknown = [r for r in params.resources if r not in available]
        if unknown:
            raise UnknownResourceError(name, unknown, sorted(available))
    row_limit = params.row_limit

    if row_limit and APP_CONFIG.APP_ENV == "prod":
        logger.warning("row_limit=%s active in prod — this caps records and skips validation", row_limit)

    with pipeline_run_lock(name):
        return _run_locked(spec, params)


def run_backfill(
    name: str,
    window: LoadWindow,
    chunk_days: int | None = None,
    row_limit: int | None = None,
) -> BackfillResult:
    """Backfill a pipeline over `window`, split into sequential chunks.

    The window is divided into consecutive sub-windows of `chunk_days` days (defaulting to the
    pipeline's `backfill_chunk_days`; 0 = the whole window in one run) and each is run in turn via
    `run_pipeline`. Chunks are independent and merge-idempotent, so a failed chunk is recorded and
    the rest still run; re-running the backfill safely fills any gaps. Running the chunks
    sequentially (rather than in parallel) keeps each within the per-pipeline run lock, avoiding the
    concurrent-state corruption that parallel same-pipeline runs cause.

    Raises UnknownPipelineError for unknown names and NotBackfillableError for non-incremental
    pipelines (validated up front). Per-chunk failures are collected, not raised.
    """
    spec = get_spec(name)
    if not spec.incremental:
        raise NotBackfillableError(name)
    resolved_days = spec.backfill_chunk_days if chunk_days is None else chunk_days
    chunks = chunk_window(window, resolved_days)
    logger.info(
        "backfill start",
        pipeline=name,
        chunks=len(chunks),
        chunk_days=resolved_days,
        start=str(window.start),
        end=str(window.end),
    )

    results: list[PipelineRunResult] = []
    failures: dict[str, str] = {}
    for chunk in chunks:
        label = f"{chunk.start}..{chunk.end or 'now'}"
        try:
            results.append(run_pipeline(name, RunParams(window=chunk, row_limit=row_limit)))
            logger.info("backfill chunk loaded", pipeline=name, chunk=label)
        except Exception as exc:  # one bad chunk shouldn't abandon the rest; report and continue
            failures[label] = str(exc)
            logger.error("backfill chunk failed", pipeline=name, chunk=label, error=str(exc))

    return BackfillResult(
        pipeline_name=name,
        window_start=window.start,
        window_end=window.end,
        chunk_days=resolved_days,
        chunks_planned=len(chunks),
        chunks_succeeded=len(results),
        chunks_failed=len(failures),
        total_rows=sum(sum(r.row_counts.values()) for r in results),
        total_duration_sec=sum(r.duration_sec for r in results),
        chunk_results=results,
        failures=failures,
    )


def _run_locked(spec: PipelineSpec, params: RunParams) -> PipelineRunResult:
    """The run body, executed while holding the pipeline's run lock."""
    row_limit = params.row_limit
    if APP_CONFIG.PIPELINE_BUFFER_MAX_ITEMS:
        # Bound peak memory: cap how many rows dlt's writers hold before flushing to file.
        # dlt.config is process-global, which is safe here: runs never overlap (the run lock),
        # and a DATA_WRITER__BUFFER_MAX_ITEMS env var still wins (dlt resolves env first).
        dlt.config["data_writer.buffer_max_items"] = APP_CONFIG.PIPELINE_BUFFER_MAX_ITEMS
    if APP_CONFIG.PIPELINE_EXTRACT_WORKERS:
        # Thread-pool size for the source's parallel resource extraction (spec.parallelize, applied
        # in _build_source). Lower it to ease off a rate-limited source or cap peak memory.
        dlt.config["extract.workers"] = APP_CONFIG.PIPELINE_EXTRACT_WORKERS
    staging = resolve_staging()  # GCS staging for BigQuery when configured, else None
    pipeline = dlt.pipeline(
        pipeline_name=spec.pipeline_name,
        destination=resolve_destination(spec.db_name),
        dataset_name=dataset_name(spec.name),
        pipelines_dir=APP_CONFIG.LOCAL_PIPELINES_DIR,  # dlt working dir stays local
        progress="log",
        staging=staging,
    )
    # The staged-load file format is per-pipeline (spec.loader_file_format): jsonl by default
    # (best for our narrow/nested pipelines), parquet as an opt-in for wide numeric tables.
    # Only applies when staging; None = dlt default otherwise.
    loader_file_format = spec.loader_file_format if staging else None
    # The _load_info audit table always has json columns (the nested LoadInfo object), which
    # BigQuery can't load from parquet, so it always stages as jsonl regardless of the
    # pipeline's data format.
    audit_file_format = "jsonl" if staging else None

    # Post-load validation, skipped when row_limit caps the data (counts wouldn't match).
    post_validate = spec.validate_fn
    if row_limit and post_validate:
        logger.info("row_limit=%s active; skipping validation for %s", row_limit, spec.name)
        post_validate = None

    started = time.perf_counter()
    # NOTE: refresh is applied to the data load only (not the pipeline), so the follow-up audit
    # runs (refresh=None) don't inherit it; dlt resolves `refresh or self.refresh`, and a
    # pipeline-level refresh would drop the append-only _load_info/_load_validation tables.
    # raise_on_failed_jobs() is defensive (dlt defaults it True), guarding against that being disabled.
    load_info, row_counts = _run_steps(pipeline, lambda: _build_source(spec, params), spec.refresh, loader_file_format)
    load_info.raise_on_failed_jobs()
    logger.info("load completed", load_ids=load_info.loads_ids)
    _load_audit(pipeline, load_info, audit_file_format)

    if post_validate is not None:
        post_validate(pipeline, row_counts)  # raises on failure -> propagates as a run failure

    return PipelineRunResult(
        pipeline_name=spec.name,
        dataset=dataset_name(spec.name),
        row_limit=row_limit,
        row_counts=row_counts,
        load_ids=list(load_info.loads_ids),
        validation_passed=True if post_validate is not None else None,
        duration_sec=time.perf_counter() - started,
        window_start=params.window.start if params.window else None,
        window_end=params.window.end if params.window else None,
    )
