"""Registry of runnable dlt pipelines + the generic by-name runner.

Maps short names to `PipelineSpec`s and runs them: build the dlt pipeline, run the source,
capture row counts, write the run-metadata audit table, run any validation, and assemble the
result. This is the single entrypoint the CLI (and later the API) use. To add a pipeline: define
a `PipelineSpec` in its module (see `dlt.base`) and add it to `REGISTRY` below.
"""

import time

import dlt

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.config.logging_config import get_logger
from dlt_gcp_demo.dlt.base import (
    PipelineRunResult,
    PipelineSpec,
    dataset_name,
    resolve_destination,
    resolve_staging,
)
from dlt_gcp_demo.dlt.marketstack import stocks_pipeline, tickers_pipeline
from dlt_gcp_demo.dlt.rest_api_pokemon import pokemon_pipeline
from dlt_gcp_demo.dlt.shopify import shopify_pipeline
from dlt_gcp_demo.dlt.weather import weather_forecast_pipeline, weather_history_pipeline

logger = get_logger(__name__)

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
    ]
}


class UnknownPipelineError(KeyError):
    """Raised when a pipeline name is not in the registry; carries the available names."""

    def __init__(self, name: str, available: list[str] | None = None) -> None:
        self.name = name
        self.available = available or []
        super().__init__(f"Unknown pipeline {name!r}. Available: {self.available}")


def list_pipelines() -> list[PipelineSpec]:
    """Return all registered pipelines."""
    return list(REGISTRY.values())


def get_spec(name: str) -> PipelineSpec:
    """Look up a pipeline spec by name. Raises UnknownPipelineError for unknown names."""
    if name not in REGISTRY:
        raise UnknownPipelineError(name, available=sorted(REGISTRY))
    return REGISTRY[name]


def run_pipeline(name: str, *, row_limit: int | None = None) -> PipelineRunResult:
    """Run a registered pipeline by name. Raises UnknownPipelineError for unknown names."""
    spec = get_spec(name)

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
    load_info = pipeline.run(spec.source(row_limit), refresh=spec.refresh, loader_file_format=loader_file_format)
    logger.info(load_info)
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
    )
