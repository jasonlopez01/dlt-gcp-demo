"""API endpoints for listing and running dlt pipelines.

Mirrors the CLI (`dlt-gcp-demo list-pipelines` / `run <name>`) over HTTP, backed by the same
registry. Running a pipeline is a long-running, blocking workload — unusual for an API, but
intentional here: it lets us deploy the same pipeline runner as a Cloud Run *service* and
compare cost/efficiency against Cloud Run *Jobs*. The deployment is IAM-gated with Cloud Run
concurrency=1 (one run per instance) and the 60-minute max request timeout.
"""

import json

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.config.logging_config import get_logger
from dlt_gcp_demo.dlt.base import PipelineRunResult, RunParams, parse_window
from dlt_gcp_demo.dlt.registry import (
    ConcurrentRunError,
    NotBackfillableError,
    UnknownPipelineError,
    UnknownResourceError,
    list_pipelines,
    run_pipeline,
)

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
