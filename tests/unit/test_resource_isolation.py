"""Integration tests for run_pipeline behaviors (real local duckdb):
- isolate_resources: one failing resource doesn't block the healthy ones.
- pre-load validation gate: a rejected batch never reaches the destination.
"""

import os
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


def _gate_spec(expected: int) -> PipelineSpec:
    @dlt.resource(name="gated", write_disposition="replace")
    def gated():
        yield from ({"id": i} for i in range(3))  # the batch has 3 rows

    @dlt.source
    def gated_source():
        yield gated()

    def validate(row_counts: dict) -> None:  # gate: require `expected` rows or reject
        actual = row_counts.get("gated", 0)
        if actual != expected:
            raise ValueError(f"gated: expected {expected} rows this load, got {actual}")

    return PipelineSpec(
        name="gate_test",
        description="gate test",
        source=lambda p: gated_source(),
        pipeline_name="gate_test",
        db_name="gate_test.duckdb",
        refresh="drop_resources",
        gate_fn=validate,  # pre-load gate on the normalized counts
    )


def test_gate_blocks_bad_batch_from_landing(monkeypatch):
    # validator expects 5 rows but the batch has 3 -> the gate must reject it *before* the load
    monkeypatch.setitem(registry.REGISTRY, "gate_test", _gate_spec(expected=5))
    path = f"{APP_CONFIG.LOCAL_PIPELINES_DIR}/gate_test.duckdb"
    if os.path.exists(path):
        os.remove(path)

    with pytest.raises(ValueError, match="expected 5 rows this load, got 3"):
        registry.run_pipeline("gate_test")

    # nothing landed: the gate dropped the pending package before load(), so the table was never created
    if os.path.exists(path):
        con = duckdb.connect(path, read_only=True)
        tables = {r[0] for r in con.execute(
            f"SELECT table_name FROM information_schema.tables WHERE table_schema = '{dataset_name('gate_test')}'"
        ).fetchall()}
        assert "gated" not in tables


def _postload_spec() -> PipelineSpec:
    @dlt.resource(name="pv", write_disposition="replace")
    def pv():
        yield from ({"id": i} for i in range(2))  # 2 rows

    @dlt.source
    def pv_source():
        yield pv()

    def validate(pipeline) -> None:  # post-load: receives the PIPELINE and queries the destination
        with pipeline.sql_client() as client:
            q = client.make_qualified_table_name("pv")
            n = client.execute_sql(f"SELECT count(*) FROM {q}")[0][0]
        if n != 2:
            raise ValueError(f"pv: expected 2 rows in the destination, got {n}")

    return PipelineSpec(
        name="pv_test",
        description="post-load validate test",
        source=lambda p: pv_source(),
        pipeline_name="pv_test",
        db_name="pv_test.duckdb",
        refresh="drop_resources",
        validate_fn=validate,  # post-load, pipeline-based (the pokemon-style contract)
    )


def test_post_load_validate_fn_receives_pipeline(monkeypatch):
    # guards the post-load validator contract (a dict-based gate would break sql_client here)
    monkeypatch.setitem(registry.REGISTRY, "pv_test", _postload_spec())
    for suffix in ("", "/pv_test.duckdb"):
        p = f"{APP_CONFIG.LOCAL_PIPELINES_DIR}{suffix}"
        if os.path.exists(p) and suffix:
            os.remove(p)

    result = registry.run_pipeline("pv_test")
    assert result.validation_passed is True

    # the data landed and the post-load validator queried the real destination
    schema = dataset_name("pv_test")
    con = duckdb.connect(f"{APP_CONFIG.LOCAL_PIPELINES_DIR}/pv_test.duckdb", read_only=True)
    assert con.execute(f"SELECT count(*) FROM {schema}.pv").fetchone()[0] == 2
