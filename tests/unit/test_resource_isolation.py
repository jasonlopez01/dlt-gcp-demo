"""Integration test for isolate_resources: one failing resource doesn't block the healthy ones.

Runs a real (local duckdb) pipeline with two good resources and one that raises, and asserts the
good resources still load while the run surfaces a ResourceRunError.
"""

from unittest.mock import patch

import dlt
import duckdb
import pytest

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.dlt import registry
from dlt_gcp_demo.dlt.base import PipelineSpec, dataset_name


def _iso_spec() -> PipelineSpec:
    @dlt.resource(name="iso_good1", write_disposition="replace")
    def good1():
        yield {"id": 1}

    @dlt.resource(name="iso_bad", write_disposition="replace")
    def bad():
        yield {"id": 1}
        raise RuntimeError("boom in iso_bad")

    @dlt.resource(name="iso_good2", write_disposition="replace")
    def good2():
        yield {"id": 2}

    @dlt.source
    def iso_source():
        yield good1()
        yield bad()
        yield good2()

    return PipelineSpec(
        name="iso_test",
        description="isolation test",
        source=lambda p: iso_source(),
        pipeline_name="iso_test",
        db_name="iso_test.duckdb",
        refresh="drop_resources",
        isolate_resources=True,
    )


def test_isolate_resources_loads_healthy_and_raises(monkeypatch):
    monkeypatch.setitem(registry.REGISTRY, "iso_test", _iso_spec())

    with patch("time.sleep"):  # skip tenacity backoff on the failing resource's retries
        with pytest.raises(registry.ResourceRunError) as exc_info:
            registry.run_pipeline("iso_test")

    # the failure names only the bad resource
    assert set(exc_info.value.failures) == {"iso_bad"}

    # ...and the healthy resources still loaded despite iso_bad failing
    schema = dataset_name("iso_test")
    con = duckdb.connect(f"{APP_CONFIG.LOCAL_PIPELINES_DIR}/iso_test.duckdb", read_only=True)
    tables = {r[0] for r in con.execute(
        f"SELECT table_name FROM information_schema.tables WHERE table_schema = '{schema}'"
    ).fetchall()}
    assert {"iso_good1", "iso_good2"} <= tables  # healthy resources loaded
    for table in ("iso_good1", "iso_good2"):
        assert con.execute(f"SELECT count(*) FROM {schema}.{table}").fetchone()[0] == 1
