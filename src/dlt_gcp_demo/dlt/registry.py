"""Registry of runnable dlt pipelines + the generic by-name runner.

Maps short names to `PipelineSpec`s and runs them: build the dlt pipeline, run the source,
capture row counts, write the run-metadata audit table, run any validation, and assemble the
result. This is the single entrypoint the CLI (and later the API) use. To add a pipeline: define
a `PipelineSpec` in its module (see `dlt.base`) and add it to `REGISTRY` below.
"""

import time
from collections.abc import Callable

import dlt
from dlt.common.exceptions import TerminalException
from tenacity import Retrying, retry_if_exception, stop_after_attempt, wait_exponential

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.config.logging_config import get_logger
from dlt_gcp_demo.dlt.base import (
    PipelineRunResult,
    PipelineSpec,
    RunParams,
    dataset_name,
    resolve_destination,
    resolve_staging,
)
from dlt_gcp_demo.dlt.demo_api import (
    demo_api_flaky_pipeline,
    demo_api_limited_pipeline,
    demo_api_pipeline,
)
from dlt_gcp_demo.dlt.marketstack import stocks_pipeline, tickers_pipeline
from dlt_gcp_demo.dlt.rest_api_pokemon import pokemon_pipeline
from dlt_gcp_demo.dlt.shopify import shopify_pipeline
from dlt_gcp_demo.dlt.weather import weather_forecast_pipeline, weather_history_pipeline

logger = get_logger(__name__)

RETRY_ATTEMPTS = 3


def _is_retryable(ex: BaseException) -> bool:
    """Retry transient failures on any step, but never terminal ones (bad config, 4xx, schema).

    dlt wraps a resource error in a (non-terminal) ResourceExtractionError, so a `TerminalException`
    ends up nested a couple levels deep — dlt's own `retry_load` only checks one level and would
    retry it. We walk the whole cause/context chain instead.
    """
    cur: BaseException | None = ex
    while cur is not None:
        if isinstance(cur, TerminalException):
            return False
        cur = cur.__cause__ or cur.__context__
    return True


def _run_with_retry(pipeline: dlt.Pipeline, build_source: Callable[[], object], **run_kwargs) -> object:
    """Run the data load, retrying transient failures with exponential backoff.

    Only transient errors retry; terminal ones (see `_is_retryable`) propagate immediately. The
    source is rebuilt each attempt because its generators are single-use. dlt commits pipeline
    state atomically with the load, so a failed-then-retried run resumes from the prior cursor.
    """
    for attempt in Retrying(
        stop=stop_after_attempt(RETRY_ATTEMPTS),
        wait=wait_exponential(multiplier=2, min=4, max=60),
        retry=retry_if_exception(_is_retryable),
        reraise=True,
    ):
        with attempt:
            return pipeline.run(build_source(), **run_kwargs)


def _build_source(spec: PipelineSpec, params: RunParams) -> object:
    """Build the pipeline's source for this run, narrowing to `params.resources` when requested."""
    source = spec.source(params)
    if params.resources:
        return source.with_resources(*params.resources)
    return source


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
    """Raised when a start/end window is given for a pipeline that has no cursor (grain is None)."""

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

    `params.window` selects the run mode: None = scheduled incremental (cursor-driven), a LoadWindow
    = explicit backfill. Raises UnknownPipelineError for unknown names, NotBackfillableError when a
    window is given for a pipeline with no cursor (grain is None).
    """
    spec = get_spec(name)
    if params.window and spec.grain is None:
        raise NotBackfillableError(name)
    if params.resources:
        # Building the source just constructs the resources (no extraction), so it's safe to
        # introspect the available names up front for a friendly error before the load runs.
        available = list(spec.source(params).resources.keys())
        unknown = [r for r in params.resources if r not in available]
        if unknown:
            raise UnknownResourceError(name, unknown, sorted(available))
    row_limit = params.row_limit

    # SEAM: a concurrency guard (reject overlapping runs of the same pipeline) will wrap this
    # body when the API lands — see PIPELINE_HANDLERS_PLAN.md §2c. CLI runs are sequential.
    if row_limit and APP_CONFIG.APP_ENV == "prod":
        logger.warning("row_limit=%s active in prod — this caps records and skips validation", row_limit)

    staging = resolve_staging()  # GCS staging for BigQuery when configured, else None
    pipeline = dlt.pipeline(
        pipeline_name=spec.pipeline_name,
        destination=resolve_destination(spec.db_name),
        dataset_name=dataset_name(spec.name),
        pipelines_dir=APP_CONFIG.LOCAL_PIPELINES_DIR,  # dlt working dir stays local
        progress="log",
        staging=staging,
    )
    # The staged-load file format is per-pipeline (spec.loader_file_format): parquet by default,
    # jsonl for pipelines with json/nested columns (BigQuery can't load those from parquet).
    # Only applies when staging; None = dlt default otherwise.
    loader_file_format = spec.loader_file_format if staging else None
    # The _load_info audit table always has json columns (the nested LoadInfo object), which
    # BigQuery can't load from parquet — so it always stages as jsonl, regardless of the
    # pipeline's data format.
    audit_file_format = "jsonl" if staging else None

    started = time.perf_counter()
    # refresh is applied to the data load only (not the pipeline), so the follow-up audit
    # runs (refresh=None) don't inherit it — dlt resolves `refresh or self.refresh`, and a
    # pipeline-level refresh would drop the append-only _load_info/_load_validation tables.
    load_info = _run_with_retry(
        pipeline,
        lambda: _build_source(spec, params),
        refresh=spec.refresh,
        loader_file_format=loader_file_format,
    )
    # Fail the run if any load job failed. dlt defaults raise_on_failed_jobs=True (so this is
    # usually redundant), but the explicit check guards against that config being disabled.
    load_info.raise_on_failed_jobs()
    # Concise string message (GCP's 'message' must be a string, not the LoadInfo object); the full
    # LoadInfo detail is persisted to the _load_info audit table below.
    logger.info("load completed", load_ids=load_info.loads_ids)
    # Capture row counts now, before the follow-up audit run overwrites the trace.
    row_counts = dict(pipeline.last_trace.last_normalize_info.row_counts)

    # Persist run metadata (audit table), preserved across runs.
    pipeline.run(
        dlt.resource([load_info], name="_load_info", max_table_nesting=0),
        refresh=None,
        write_disposition="append",
        loader_file_format=audit_file_format,
    )

    validation_passed: bool | None = None
    if spec.validate_fn and row_limit:
        logger.info("row_limit=%s active; skipping validation for %s", row_limit, spec.name)
    elif spec.validate_fn:
        spec.validate_fn(pipeline)  # raises on failure
        validation_passed = True

    return PipelineRunResult(
        pipeline_name=spec.name,
        dataset=dataset_name(spec.name),
        row_limit=row_limit,
        row_counts=row_counts,
        load_ids=load_info.loads_ids,
        validation_passed=validation_passed,
        duration_sec=time.perf_counter() - started,
        window_start=params.window.start if params.window else None,
        window_end=params.window.end if params.window else None,
    )
