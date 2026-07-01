from typer.testing import CliRunner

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
