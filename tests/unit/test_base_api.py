from fastapi.testclient import TestClient

from dlt_gcp_demo.main_api import app

client = TestClient(app)


def test_healthcheck_returns_ok():
    response = client.get("/healthcheck")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"


def test_list_pipelines_returns_registered():
    response = client.get("/api/pipelines")
    assert response.status_code == 200
    names = [p["name"] for p in response.json()]
    assert "pokemon" in names


def test_run_unknown_pipeline_returns_404():
    response = client.post("/api/pipelines/does-not-exist/runs")
    assert response.status_code == 404
    assert "Unknown pipeline" in response.json()["detail"]
