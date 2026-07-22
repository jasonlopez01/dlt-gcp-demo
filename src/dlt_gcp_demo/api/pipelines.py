"""API endpoints for listing and running dlt pipelines.

Mirrors the CLI (`dlt-gcp-demo list-pipelines` / `run <name>`) over HTTP, backed by the same
registry. Running a pipeline is a long-running, blocking workload — unusual for an API, but
intentional here: it lets us deploy the same pipeline runner as a Cloud Run *service* and
compare cost/efficiency against Cloud Run *Jobs*. The deployment is IAM-gated with Cloud Run
concurrency=1 (one run per instance) and the 60-minute max request timeout.
"""

import json

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel, Field

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.config.logging_config import get_logger
from dlt_gcp_demo.dlt.base import PipelineRunResult, RunParams, chunk_window, parse_window
from dlt_gcp_demo.dlt.registry import (
    ConcurrentRunError,
    NotBackfillableError,
    UnknownPipelineError,
    UnknownResourceError,
    get_spec,
    list_pipelines,
    run_pipeline,
)
from dlt_gcp_demo.utils.cloud_tasks import enqueue_http_task

logger = get_logger(__name__)

router = APIRouter(prefix="/api/pipelines", tags=["pipelines"])


class PipelineInfo(BaseModel):
    """A registered pipeline as exposed by the listing endpoint."""

    name: str = Field(description="Short registry name used to run the pipeline.")
    description: str = Field(description="One-line description of the pipeline.")


@router.get("", response_model=list[PipelineInfo])
def get_pipelines() -> list[PipelineInfo]:
    """List the registered dlt pipelines."""
    return [PipelineInfo(name=s.name, description=s.description) for s in list_pipelines()]


@router.post("/{name}/runs", response_model=PipelineRunResult)
def create_run(
    name: str,
    row_limit: int | None = None,
    full: bool = False,
    start: str | None = None,
    end: str | None = None,
    resource: list[str] | None = Query(default=None),
) -> PipelineRunResult:
    """Run a pipeline synchronously and return its result.

    Blocking by design (see module docstring). Defined as a sync `def` so FastAPI runs it in the
    threadpool rather than blocking the event loop. row_limit precedence mirrors the CLI:
    `--full` wins, then an explicit row_limit, else the configured PIPELINE_ROW_LIMIT.

    `start`/`end` request an explicit backfill window as inclusive dates ('YYYY-MM-DD'; the whole
    `end` day is loaded). Omit both for a scheduled incremental run. Reference/forecast pipelines
    reject a window (422). A run already in progress for the same pipeline returns 409.
    """
    limit = None if full else (row_limit if row_limit is not None else APP_CONFIG.PIPELINE_ROW_LIMIT)
    logger.info("api pipeline run requested", pipeline=name, row_limit=limit, start=start, end=end, resource=resource)
    try:
        window = parse_window(start, end)  # ValueError on a malformed/invalid window -> bad request
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    try:
        result = run_pipeline(
            name, RunParams(row_limit=limit, window=window, resources=tuple(resource) if resource else None)
        )
    except UnknownPipelineError as exc:
        raise HTTPException(status_code=404, detail=f"Unknown pipeline '{exc.name}'. Available: {exc.available}")
    except (NotBackfillableError, UnknownResourceError) as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    except ConcurrentRunError as exc:
        # Another run of this pipeline holds the run lock; the client can retry after it finishes.
        raise HTTPException(status_code=409, detail=str(exc))
    # A load/validation error (e.g. a ValueError from validate_fn) is a server-side failure, not a
    # bad request — let it propagate to a 500 rather than mislabeling it 422.
    # Also log the result as structured fields so it lands in Cloud Logging (jsonPayload).
    logger.info("pipeline run result", **json.loads(result.model_dump_json()))
    return result


class BackfillEnqueued(BaseModel):
    """Response for an enqueued backfill: the chunk plan handed off to Cloud Tasks."""

    pipeline: str = Field(description="Pipeline being backfilled.")
    chunks_enqueued: int = Field(description="Number of chunk tasks enqueued.")
    chunk_days: int = Field(description="Days per chunk (0 = the whole window in one task).")
    windows: list[str] = Field(description="Chunk windows enqueued, as 'start..end'.")
    queue: str = Field(description="Cloud Tasks queue the chunks were enqueued to.")


@router.post("/{name}/backfills", response_model=BackfillEnqueued, status_code=202)
def create_backfill(
    name: str,
    request: Request,
    start: str,
    end: str | None = None,
    chunk_days: int | None = None,
) -> BackfillEnqueued:
    """Fan a backfill out over Cloud Tasks: one task per chunk, each a POST to /runs. Returns 202.

    Async by design: chunks run across short service invocations, so no single long HTTP connection
    is held (the fix for long backfills via the service). The queue's concurrency keeps
    same-pipeline chunks sequential and lock-safe. 404 unknown pipeline; 422 non-incremental or bad
    window; 503 when Cloud Tasks isn't configured. `start` is required; `chunk_days` overrides the
    pipeline's `backfill_chunk_days`.
    """
    if not (APP_CONFIG.CLOUD_TASKS_QUEUE and APP_CONFIG.CLOUD_TASKS_LOCATION):
        raise HTTPException(status_code=503, detail="Backfill fan-out is not configured (CLOUD_TASKS_QUEUE unset).")
    try:
        spec = get_spec(name)
    except UnknownPipelineError as exc:
        raise HTTPException(status_code=404, detail=f"Unknown pipeline '{exc.name}'. Available: {exc.available}")
    if not spec.incremental:
        raise HTTPException(status_code=422, detail=str(NotBackfillableError(name)))
    try:
        window = parse_window(start, end)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    assert window is not None  # start is a required query param, so parse_window returns a window

    resolved_days = spec.backfill_chunk_days if chunk_days is None else chunk_days
    chunks = chunk_window(window, resolved_days)
    base = (APP_CONFIG.SERVICE_BASE_URL or str(request.base_url)).rstrip("/")
    windows = []
    for chunk in chunks:
        q = f"full=true&start={chunk.start}" + (f"&end={chunk.end}" if chunk.end else "")
        enqueue_http_task(f"{base}/api/pipelines/{name}/runs?{q}", oidc_audience=base)
        windows.append(f"{chunk.start}..{chunk.end or 'now'}")
    logger.info("backfill enqueued", pipeline=name, chunks=len(chunks), chunk_days=resolved_days)
    return BackfillEnqueued(
        pipeline=name,
        chunks_enqueued=len(chunks),
        chunk_days=resolved_days,
        windows=windows,
        queue=APP_CONFIG.CLOUD_TASKS_QUEUE,
    )
