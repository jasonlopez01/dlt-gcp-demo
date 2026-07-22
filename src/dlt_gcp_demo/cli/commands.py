import os
import subprocess
import sys

import typer
from rich.console import Console
from rich.table import Table

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.config.logging_config import get_logger
from dlt_gcp_demo.dlt.base import BackfillResult, PipelineRunResult, RunParams, parse_window
from dlt_gcp_demo.dlt.registry import (
    ConcurrentRunError,
    NotBackfillableError,
    UnknownPipelineError,
    UnknownResourceError,
    get_spec,
    list_pipelines,
    run_backfill,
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


def _render_backfill_result(result: BackfillResult) -> None:
    """Print a chunked-backfill summary + any failed chunks as a rich table."""
    end = result.window_end.isoformat() if result.window_end else "now"
    status = "[green]ok[/green]" if not result.chunks_failed else f"[red]{result.chunks_failed} failed[/red]"
    console.print(
        f"[bold]{result.pipeline_name}[/bold] backfill {result.window_start.isoformat()} → {end} "
        f"(chunk_days={result.chunk_days}, {result.chunks_succeeded}/{result.chunks_planned} chunks {status}, "
        f"{result.total_rows} rows, {round(result.total_duration_sec, 1)}s)"
    )
    if result.failures:
        table = Table("Failed chunk", "Error")
        for win, err in result.failures.items():
            table.add_row(win, err)
        console.print(table)


@app.command()
def backfill(
    name: str = typer.Argument(help="Pipeline name to backfill (incremental pipelines only)."),
    start: str = typer.Option(..., "--start", help="Backfill window start date 'YYYY-MM-DD' (inclusive)."),
    end: str | None = typer.Option(
        None, "--end", help="Backfill window end date 'YYYY-MM-DD' (inclusive). Default: source's natural end (now)."
    ),
    chunk_days: int | None = typer.Option(
        None, "--chunk-days", help="Days per chunk; overrides the pipeline default (0 = whole window in one run)."
    ),
    row_limit: int | None = typer.Option(None, "--row-limit", help="Cap each resource to N records per chunk."),
    output: str = typer.Option(
        "table", "--output", help="Result format: 'table' (human) or 'json' (a BackfillResult line)."
    ),
) -> None:
    """Backfill an incremental pipeline over a date window, split into sequential chunks.

    The window is divided into sub-windows of --chunk-days (or the pipeline's configured default),
    each loaded in turn — bounding per-chunk memory/time and making big backfills resumable. Chunks
    merge-idempotently, so re-running safely fills any gaps a failed chunk left. Exits non-zero if
    any chunk failed.
    """
    try:
        window = parse_window(start, end)
    except ValueError as exc:
        logger.error("invalid backfill window", pipeline=name, error=str(exc))
        console.print(f"[red]{exc}[/red]")
        raise typer.Exit(code=1)
    assert window is not None  # start is required, so parse_window returns a window (never None)
    try:
        result = run_backfill(name, window, chunk_days=chunk_days, row_limit=row_limit)
    except UnknownPipelineError as exc:
        logger.error("unknown pipeline", pipeline=name)
        console.print(f"[red]Unknown pipeline '{name}'.[/red] Available: {exc.available}")
        raise typer.Exit(code=1)
    except NotBackfillableError as exc:
        logger.error("pipeline not backfillable", pipeline=name)
        console.print(f"[red]{exc}[/red]")
        raise typer.Exit(code=1)
    if output == "json":
        typer.echo(result.model_dump_json())
    else:
        _render_backfill_result(result)
    if result.chunks_failed:
        raise typer.Exit(code=1)  # partial failure — surface it to schedulers/operators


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
