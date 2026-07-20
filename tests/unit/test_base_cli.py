import json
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
