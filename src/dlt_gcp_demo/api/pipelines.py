"""API endpoints for listing and running dlt pipelines.

Mirrors the CLI (`dlt-gcp-demo list-pipelines` / `run <name>`) over HTTP, backed by the same
registry. Running a pipeline is a long-running, blocking workload — unusual for an API, but
intentional here: it lets us deploy the same pipeline runner as a Cloud Run *service* and
compare cost/efficiency against Cloud Run *Jobs*. The deployment is IAM-gated with Cloud Run
concurrency=1 (one run per instance) and the 60-minute max request timeout.
"""

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.config.logging_config import get_logger
from dlt_gcp_demo.dlt.base import PipelineRunResult
from dlt_gcp_demo.dlt.registry import UnknownPipelineError, list_pipelines, run_pipeline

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
def create_run(name: str, row_limit: int | None = None, full: bool = False) -> PipelineRunResult:
    """Run a pipeline synchronously and return its result.

    Blocking by design (see module docstring). Defined as a sync `def` so FastAPI runs it in the
    threadpool rather than blocking the event loop. row_limit precedence mirrors the CLI:
    `--full` wins, then an explicit row_limit, else the configured PIPELINE_ROW_LIMIT.
    """
    limit = None if full else (row_limit if row_limit is not None else APP_CONFIG.PIPELINE_ROW_LIMIT)
    logger.info("api pipeline run requested", pipeline=name, row_limit=limit)
    try:
        return run_pipeline(name, row_limit=limit)
    except UnknownPipelineError as exc:
        raise HTTPException(
            status_code=404, detail=f"Unknown pipeline '{exc.name}'. Available: {exc.available}"
        )
