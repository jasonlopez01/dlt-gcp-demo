import os
import subprocess
import sys

import typer
from rich.console import Console
from rich.table import Table

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.config.logging_config import get_logger
from dlt_gcp_demo.dlt.base import PipelineRunResult, RunParams, parse_window
from dlt_gcp_demo.dlt.registry import (
    ConcurrentRunError,
    NotBackfillableError,
    UnknownPipelineError,
    UnknownResourceError,
    get_spec,
    list_pipelines,
    run_pipeline,
)

app = typer.Typer(no_args_is_help=True)
console = Console()
logger = get_logger(__name__)


def _render_run_result(result: PipelineRunResult) -> None:
    """Print a pipeline run summary + per-table row counts as a rich table."""
    validation = {True: "[green]passed[/green]", False: "[red]failed[/red]", None: "skipped"}[result.validation_passed]
    backfill = ""
    if result.window_start:
        end = result.window_end.isoformat() if result.window_end else "now"
        backfill = f", backfill: {result.window_start.isoformat()} → {end}"
    console.print(
        f"[bold]{result.pipeline_name}[/bold] → {result.destination}:{result.dataset} "
        f"(row_limit={result.row_limit}, {result.duration_sec}s, validation: {validation}{backfill})"
    )
    table = Table("Table", "Rows")
    for name, count in sorted(result.row_counts.items()):
        table.add_row(name, str(count))
    console.print(table)


@app.command()
def run(
    name: str = typer.Argument(help="Pipeline name to run (see 'list-pipelines')."),
    row_limit: int | None = typer.Option(None, "--row-limit", help="Cap each resource to N records."),
    full: bool = typer.Option(False, "--full", help="Full load; ignore the configured row limit."),
    start: str | None = typer.Option(
        None, "--start", help="Backfill window start date 'YYYY-MM-DD' (inclusive); incremental pipelines only."
    ),
    end: str | None = typer.Option(
        None,
        "--end",
        help="Backfill window end date 'YYYY-MM-DD' (inclusive; the whole named day is loaded). Default: now.",
    ),
    resource: list[str] | None = typer.Option(
        None, "--resource", help="Run only this resource (repeatable). Default: all of the pipeline's resources."
    ),
    output: str = typer.Option(
        "table",
        "--output",
        help="Result format: 'table' (human) or 'json' (one PipelineRunResult line, for scripting).",
    ),
) -> None:
    """Run a registered dlt pipeline by name.

    With no --start/--end the pipeline runs incrementally (cursor-driven). Passing a window
    backfills exactly that inclusive date range; reference/forecast pipelines reject it.
    --resource narrows the run to a subset of the pipeline's resources (e.g. re-run just one
    that failed, or schedule resources independently so one failure can't block the others).
    --output json emits the same PipelineRunResult the API returns, for machine capture.
    """
    limit = None if full else (row_limit if row_limit is not None else APP_CONFIG.PIPELINE_ROW_LIMIT)
    # Parse the window first: a bad --start/--end is a request error, distinct from a run failure.
    try:
        window = parse_window(start, end)
    except ValueError as exc:
        logger.error("invalid backfill window", pipeline=name, error=str(exc))
        console.print(f"[red]{exc}[/red]")
        raise typer.Exit(code=1)
    # Run errors are handled by type; a load/validation failure (e.g. a ValueError from validate_fn)
    # is left to propagate as a real failure rather than being mislabeled an invalid request.
    try:
        result = run_pipeline(
            name, RunParams(row_limit=limit, window=window, resources=tuple(resource) if resource else None)
        )
    except UnknownPipelineError as exc:
        logger.error("unknown pipeline", pipeline=name)
        console.print(f"[red]Unknown pipeline '{name}'.[/red] Available: {exc.available}")
        raise typer.Exit(code=1)
    except NotBackfillableError as exc:
        logger.error("pipeline not backfillable", pipeline=name)
        console.print(f"[red]{exc}[/red]")
        raise typer.Exit(code=1)
    except UnknownResourceError as exc:
        logger.error("unknown resource", pipeline=name, unknown=exc.unknown)
        console.print(f"[red]{exc}[/red]")
        raise typer.Exit(code=1)
    except ConcurrentRunError as exc:
        # Another run of this pipeline holds the run lock; fail fast and let the scheduler retry.
        logger.error("pipeline already running", pipeline=name)
        console.print(f"[red]{exc}[/red]")
        raise typer.Exit(code=1)
    if output == "json":
        # Plain stdout (not rich) so the line is a clean, greppable PipelineRunResult — the same
        # shape the API returns, so CLI and API benchmark captures are identical.
        typer.echo(result.model_dump_json())
    else:
        _render_run_result(result)


@app.command("list-pipelines")
def list_pipelines_cmd() -> None:
    """List the registered dlt pipelines."""
    table = Table("Name", "Description")
    for spec in list_pipelines():
        table.add_row(spec.name, spec.description)
    console.print(table)


@app.command()
def show(name: str = typer.Argument(help="Pipeline name to inspect (see 'list-pipelines').")) -> None:
    """Launch dlt's workspace dashboard for a pipeline (local duckdb inspection)."""
    try:
        spec = get_spec(name)
    except UnknownPipelineError as exc:
        logger.error("unknown pipeline", pipeline=name)
        console.print(f"[red]Unknown pipeline '{name}'.[/red] Available: {exc.available}")
        raise typer.Exit(code=1)

    # Launch dlt's dashboard via its CLI (no Python API). For local duckdb, point it at the
    # pipeline's db file; for other destinations dlt resolves credentials from config as usual.
    env = os.environ.copy()
    if APP_CONFIG.PIPELINE_DESTINATION == "duckdb":
        env["DESTINATION__DUCKDB__CREDENTIALS__DATABASE"] = f"{APP_CONFIG.LOCAL_PIPELINES_DIR}/{spec.db_name}"
    # The dashboard renders dataset previews that can exceed marimo's default output cap;
    # raise it (unless the user already set their own value).
    env.setdefault("MARIMO_OUTPUT_MAX_BYTES", "50000000")
    cmd = [
        sys.executable,
        "-m",
        "dlt",
        "pipeline",
        "--pipelines-dir",
        APP_CONFIG.LOCAL_PIPELINES_DIR,
        spec.pipeline_name,
        "show",
    ]
    raise typer.Exit(code=subprocess.run(cmd, env=env).returncode)
