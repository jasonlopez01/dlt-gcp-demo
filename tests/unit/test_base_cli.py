import json
from datetime import date
from unittest.mock import patch

from typer.testing import CliRunner

from dlt_gcp_demo.cli import commands
from dlt_gcp_demo.dlt.base import PipelineRunResult
from dlt_gcp_demo.main_cli import app

runner = CliRunner()


def test_help_exits_successfully():
    result = runner.invoke(app, ["--help"])
    assert result.exit_code == 0


def test_help_lists_commands():
    result = runner.invoke(app, ["--help"])
    assert "run" in result.output
    assert "list-pipelines" in result.output
    assert "show" in result.output


def test_list_pipelines_shows_registered():
    result = runner.invoke(app, ["list-pipelines"])
    assert result.exit_code == 0
    assert "pokemon" in result.output


def test_run_unknown_pipeline_exits_nonzero():
    result = runner.invoke(app, ["run", "does-not-exist"])
    assert result.exit_code != 0
    assert "Unknown pipeline" in result.output


def test_run_output_json_emits_one_parseable_result_line():
    # --output json emits the same PipelineRunResult the API returns, as a clean stdout line
    # (no rich formatting) so benchmark/scripting captures are identical across CLI and API.
    fake = PipelineRunResult(
        pipeline_name="pokemon",
        dataset="pokemon_stage",
        row_limit=None,
        duration_sec=12.34,
        row_counts={"pokemon": 1351, "_dlt_loads": 1},  # internal table dropped by the model
        validation_passed=True,
        load_ids=["123.45"],
    )
    with patch.object(commands, "run_pipeline", return_value=fake):
        result = runner.invoke(app, ["run", "pokemon", "--full", "--output", "json"])
    assert result.exit_code == 0
    payload = json.loads(result.stdout.strip())
    assert payload["pipeline_name"] == "pokemon"
    assert payload["row_counts"] == {"pokemon": 1351}  # _dlt_* excluded
    assert payload["duration_sec"] == 12.34
    assert payload["validation_passed"] is True


def test_backfill_non_incremental_exits_nonzero():
    # pokemon is reference data (not incremental); backfill is rejected before any load
    result = runner.invoke(app, ["backfill", "pokemon", "--start", "2024-01-01"])
    assert result.exit_code != 0
    assert "not backfillable" in result.output.lower()


def test_backfill_output_json_emits_backfill_result():
    from dlt_gcp_demo.dlt.base import BackfillResult

    fake = BackfillResult(
        pipeline_name="weather_history",
        window_start=date(2024, 1, 1),
        window_end=date(2024, 1, 20),
        chunk_days=7,
        chunks_planned=3,
        chunks_succeeded=3,
        chunks_failed=0,
        total_rows=210,
        total_duration_sec=12.3,
    )
    with patch.object(commands, "run_backfill", return_value=fake):
        result = runner.invoke(
            app, ["backfill", "weather_history", "--start", "2024-01-01", "--end", "2024-01-20", "--output", "json"]
        )
    assert result.exit_code == 0
    payload = json.loads(result.stdout.strip())
    assert payload["chunks_planned"] == 3 and payload["total_rows"] == 210
