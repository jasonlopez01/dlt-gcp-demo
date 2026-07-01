import os
import subprocess
import sys

import typer
from rich.console import Console
from rich.table import Table

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.config.logging_config import get_logger
from dlt_gcp_demo.dlt.base import PipelineRunResult
from dlt_gcp_demo.dlt.registry import (
    UnknownPipelineError,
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
    console.print(
        f"[bold]{result.pipeline_name}[/bold] → {result.destination}:{result.dataset} "
        f"(row_limit={result.row_limit}, {result.duration_sec}s, validation: {validation})"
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
) -> None:
    """Run a registered dlt pipeline by name."""
    limit = None if full else (row_limit if row_limit is not None else APP_CONFIG.PIPELINE_ROW_LIMIT)
    try:
        result = run_pipeline(name, row_limit=limit)
    except UnknownPipelineError as exc:
        logger.error("unknown pipeline", pipeline=name)
        console.print(f"[red]Unknown pipeline '{name}'.[/red] Available: {exc.available}")
        raise typer.Exit(code=1)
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
