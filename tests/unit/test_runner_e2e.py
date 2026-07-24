"""End-to-end runner tests against real local duckdb loads (no network, no GCP).

These pin the load semantics that matter most, per strategy:
- replace: re-runs don't duplicate,
- append: re-runs accumulate,
- merge + lookback: the re-fetched overlap is idempotent and revisions apply,
- incremental cursor: persists across runs, and a row-capped run (`add_limit` closing the
  generator early) commits the cursor for exactly the yielded rows,
- post-load validation: receives (pipeline, row_counts), passes and fails correctly,
- --resource narrowing and the per-pipeline run lock.

They also pin the dlt internals the runner depends on (drop_pending_packages, last_trace row
counts, add_limit closing generators), so a dlt upgrade that changes them fails loudly here.
"""

import dlt
import duckdb
import pytest

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.dlt import registry
from dlt_gcp_demo.dlt.base import (
    PipelineSpec,
    RunParams,
    dataset_name,
    incremental_rows,
    parse_datetime,
)
from dlt_gcp_demo.utils.run_lock import ConcurrentRunError, pipeline_run_lock


@pytest.fixture
def pipelines_dir(tmp_path, monkeypatch):
    """Isolate dlt state, duckdb files, and run locks into a per-test tmp dir."""
    monkeypatch.setattr(APP_CONFIG, "LOCAL_PIPELINES_DIR", str(tmp_path))
    return tmp_path


def _table(name: str, table: str, order_by: str = "1"):
    """Rows of a loaded table, read straight from the duckdb file."""
    con = duckdb.connect(f"{APP_CONFIG.LOCAL_PIPELINES_DIR}/{name}.duckdb", read_only=True)
    try:
        return con.execute(f"select * from {dataset_name(name)}.{table} order by {order_by}").fetchall()
    finally:
        con.close()


def _count(name: str, table: str) -> int:
    con = duckdb.connect(f"{APP_CONFIG.LOCAL_PIPELINES_DIR}/{name}.duckdb", read_only=True)
    try:
        return con.execute(f"select count(*) from {dataset_name(name)}.{table}").fetchone()[0]
    finally:
        con.close()


def _make_spec(name: str, rows: list[dict], *, write_disposition: str = "replace", **spec_kwargs) -> PipelineSpec:
    """A spec loading `rows` (snapshotted at each extract) into an 'items' table."""

    @dlt.source
    def src():
        yield dlt.resource(iter(list(rows)), name="items", write_disposition=write_disposition)

    defaults = {"refresh": "drop_resources"}
    return PipelineSpec(
        name=name,
        description="e2e test",
        source=lambda p: src(),
        pipeline_name=name,
        db_name=f"{name}.duckdb",
        **{**defaults, **spec_kwargs},
    )


def _incremental_spec(name: str, rows: list[dict]) -> PipelineSpec:
    """An incremental merge spec over `rows` ({id, ts, value}), mimicking an updated_since API.

    The fetch honors the resolved window start (like a real `updated_since` filter), and the
    shared `incremental_rows` loop owns the cursor (state_key 'last_ts', lookback 1 day).
    """

    @dlt.resource(name="events", write_disposition="merge", primary_key="id")
    def events(window=None):
        def fetch(start, end):
            return iter([r for r in rows if parse_datetime(r["ts"]) >= start])

        yield from incremental_rows(
            fetch,
            cursor_from_row=lambda r: r["ts"],
            default_start=parse_datetime("2024-01-01"),
            lookback_days=1,
            window=window,
            state_key="last_ts",
        )

    @dlt.source
    def src(window=None):
        yield events(window=window)

    return PipelineSpec(
        name=name,
        description="e2e incremental test",
        source=lambda p: src(window=p.window),
        pipeline_name=name,
        db_name=f"{name}.duckdb",
        refresh=None,
        incremental=True,
    )


def _stored_cursor(name: str, key: str):
    """Dig the stored cursor value out of the pipeline's persisted state."""
    pipeline = dlt.attach(pipeline_name=name, pipelines_dir=APP_CONFIG.LOCAL_PIPELINES_DIR)

    def find(node):
        if isinstance(node, dict):
            if key in node:
                return node[key]
            for value in node.values():
                found = find(value)
                if found is not None:
                    return found
        return None

    return find(pipeline.state)


# ── load strategies ──


def test_replace_rerun_does_not_duplicate(pipelines_dir, monkeypatch):
    rows = [{"id": 1}, {"id": 2}]
    monkeypatch.setitem(registry.REGISTRY, "e2e_replace", _make_spec("e2e_replace", rows))
    registry.run_pipeline("e2e_replace")
    result = registry.run_pipeline("e2e_replace")
    assert result.row_counts == {"items": 2}
    assert _count("e2e_replace", "items") == 2  # replaced, not appended


def test_append_rerun_accumulates(pipelines_dir, monkeypatch):
    rows = [{"id": 1}, {"id": 2}]
    spec = _make_spec("e2e_append", rows, write_disposition="append", refresh=None)
    monkeypatch.setitem(registry.REGISTRY, "e2e_append", spec)
    registry.run_pipeline("e2e_append")
    registry.run_pipeline("e2e_append")
    assert _count("e2e_append", "items") == 4


def test_merge_lookback_applies_revisions_without_duplicates(pipelines_dir, monkeypatch):
    rows = [
        {"id": 1, "ts": "2024-01-01T00:00:00Z", "value": 1},
        {"id": 2, "ts": "2024-01-02T00:00:00Z", "value": 1},
        {"id": 3, "ts": "2024-01-03T00:00:00Z", "value": 1},
    ]
    monkeypatch.setitem(registry.REGISTRY, "e2e_merge", _incremental_spec("e2e_merge", rows))
    first = registry.run_pipeline("e2e_merge")
    assert first.row_counts == {"events": 3}
    assert _stored_cursor("e2e_merge", "last_ts") == "2024-01-03T00:00:00Z"

    # the source revises a row inside the lookback window and grows by one
    rows[2]["value"] = 2
    rows.append({"id": 4, "ts": "2024-01-04T00:00:00Z", "value": 1})

    second = registry.run_pipeline("e2e_merge")
    # cursor Jan 3 minus 1 day lookback -> re-fetches Jan 2 onward: ids 2, 3 (revised), 4
    assert second.row_counts == {"events": 3}
    loaded = _table("e2e_merge", "events", order_by="id")
    assert len(loaded) == 4  # merge: no duplicates from the overlap
    id3 = _table("e2e_merge", "events", order_by="id")[2]
    assert 2 in id3  # the revision landed
    assert _stored_cursor("e2e_merge", "last_ts") == "2024-01-04T00:00:00Z"


def test_row_cap_commits_cursor_for_yielded_rows_only(pipelines_dir, monkeypatch):
    rows = [
        {"id": 1, "ts": "2024-01-01T00:00:00Z", "value": 1},
        {"id": 2, "ts": "2024-01-02T00:00:00Z", "value": 1},
        {"id": 3, "ts": "2024-01-03T00:00:00Z", "value": 1},
    ]
    monkeypatch.setitem(registry.REGISTRY, "e2e_cap", _incremental_spec("e2e_cap", rows))
    result = registry.run_pipeline("e2e_cap", RunParams(row_limit=2))
    assert result.row_counts == {"events": 2}
    # add_limit closed the generator at the cap; the GeneratorExit path committed the cursor
    # for exactly the yielded rows (not the full batch)
    assert _stored_cursor("e2e_cap", "last_ts") == "2024-01-02T00:00:00Z"

    # the next full run resumes from the capped cursor (minus lookback) and completes the table
    registry.run_pipeline("e2e_cap")
    assert _count("e2e_cap", "events") == 3
    assert _stored_cursor("e2e_cap", "last_ts") == "2024-01-03T00:00:00Z"


# ── post-load validation ──


def test_validate_fn_receives_pipeline_and_counts_and_passes(pipelines_dir, monkeypatch):
    seen = {}

    def validate(pipeline, row_counts):
        seen["counts"] = row_counts
        with pipeline.sql_client() as client:  # the pipeline handle can query the destination
            q = client.make_qualified_table_name("items")
            seen["persisted"] = client.execute_sql(f"select count(*) from {q}")[0][0]

    spec = _make_spec("e2e_validate", [{"id": 1}, {"id": 2}], validate_fn=validate)
    monkeypatch.setitem(registry.REGISTRY, "e2e_validate", spec)
    result = registry.run_pipeline("e2e_validate")
    assert result.validation_passed is True
    assert seen["counts"] == {"items": 2}
    assert seen["persisted"] == 2


def test_validate_fn_failure_fails_the_run_after_load(pipelines_dir, monkeypatch):
    def validate(pipeline, row_counts):
        raise ValueError("expected 5 rows this load, got 2")

    spec = _make_spec("e2e_valfail", [{"id": 1}, {"id": 2}], validate_fn=validate)
    monkeypatch.setitem(registry.REGISTRY, "e2e_valfail", spec)
    with pytest.raises(ValueError, match="expected 5 rows"):
        registry.run_pipeline("e2e_valfail")
    # post-load validation: the data landed before the check failed (idempotent re-run recovers)
    assert _count("e2e_valfail", "items") == 2


def test_validation_skipped_under_row_limit(pipelines_dir, monkeypatch):
    def validate(pipeline, row_counts):
        raise AssertionError("must not run under a row cap")

    spec = _make_spec("e2e_valskip", [{"id": 1}, {"id": 2}], validate_fn=validate)
    monkeypatch.setitem(registry.REGISTRY, "e2e_valskip", spec)
    result = registry.run_pipeline("e2e_valskip", RunParams(row_limit=1))
    assert result.validation_passed is None
    assert result.row_counts == {"items": 1}


def test_buffer_cap_config_is_applied_to_dlt(pipelines_dir, monkeypatch):
    # PIPELINE_BUFFER_MAX_ITEMS routes through dlt.config into the buffered writer's injected
    # configuration (the memory-tuning knob; see app_config for the measurements behind it)
    from dlt.common.configuration import resolve_configuration
    from dlt.common.data_writers.buffered import BufferedDataWriter

    monkeypatch.setattr(APP_CONFIG, "PIPELINE_BUFFER_MAX_ITEMS", 7)
    spec = _make_spec("e2e_buffer", [{"id": 1}])
    monkeypatch.setitem(registry.REGISTRY, "e2e_buffer", spec)
    result = registry.run_pipeline("e2e_buffer")
    assert result.row_counts == {"items": 1}

    resolved = resolve_configuration(BufferedDataWriter.BufferedDataWriterConfiguration())
    assert resolved.buffer_max_items == 7


def test_audit_write_drift_does_not_fail_the_run(pipelines_dir, monkeypatch):
    # reproduce the 2026-07-13 incident: dlt's stored schema lists the audit table but the
    # destination doesn't have it (e.g. a recreated database), so the audit append sees no
    # schema delta, skips the CREATE, and aborts. The run must survive: the data load succeeded.
    spec = _make_spec("e2e_drift", [{"id": 1}, {"id": 2}])
    monkeypatch.setitem(registry.REGISTRY, "e2e_drift", spec)
    registry.run_pipeline("e2e_drift")  # creates items + _load_info, schema now lists both

    con = duckdb.connect(f"{APP_CONFIG.LOCAL_PIPELINES_DIR}/e2e_drift.duckdb")
    con.execute(f"drop table {dataset_name('e2e_drift')}._load_info")  # drift: schema kept, table gone
    con.close()

    result = registry.run_pipeline("e2e_drift")  # audit write fails inside; run must not
    assert result.row_counts == {"items": 2}
    assert _count("e2e_drift", "items") == 2


# ── resource narrowing + run lock ──


def test_resource_narrowing_loads_only_selected(pipelines_dir, monkeypatch):
    @dlt.source
    def two():
        yield dlt.resource(iter([{"id": 1}]), name="alpha", write_disposition="replace")
        yield dlt.resource(iter([{"id": 2}]), name="beta", write_disposition="replace")

    spec = PipelineSpec(
        name="e2e_narrow",
        description="e2e narrowing test",
        source=lambda p: two(),
        pipeline_name="e2e_narrow",
        db_name="e2e_narrow.duckdb",
        refresh="drop_resources",
    )
    monkeypatch.setitem(registry.REGISTRY, "e2e_narrow", spec)
    result = registry.run_pipeline("e2e_narrow", RunParams(resources=("alpha",)))
    assert result.row_counts == {"alpha": 1}


def test_concurrent_run_rejected_by_lock(pipelines_dir, monkeypatch):
    spec = _make_spec("e2e_lock", [{"id": 1}])
    monkeypatch.setitem(registry.REGISTRY, "e2e_lock", spec)
    with pipeline_run_lock("e2e_lock"):  # another "run" already holds the lock
        with pytest.raises(ConcurrentRunError):
            registry.run_pipeline("e2e_lock")
    # released: the pipeline runs normally again
    assert registry.run_pipeline("e2e_lock").row_counts == {"items": 1}


# ── chunked backfill (run_backfill) ──


def _windowed_spec(name: str, rows: list[dict]):
    """Incremental merge spec whose fetch honors BOTH window ends, so chunks partition cleanly.

    rows: [{id, ts (ISO), value}]. Unlike `_incremental_spec` (updated_since-style, start-only),
    this filters start <= ts <= end so a chunk loads exactly its sub-window — lets the backfill
    tests assert chunked == single-window.
    """

    @dlt.resource(name="events", write_disposition="merge", primary_key="id")
    def events(window=None):
        def fetch(start, end):
            return iter([r for r in rows if start <= parse_datetime(r["ts"]) <= end])

        yield from incremental_rows(
            fetch,
            cursor_from_row=lambda r: r["ts"],
            default_start=parse_datetime("2024-01-01"),
            lookback_days=0,
            window=window,
            state_key="last_ts",
        )

    @dlt.source
    def src(window=None):
        yield events(window=window)

    return PipelineSpec(
        name=name,
        description="e2e backfill test",
        source=lambda p: src(window=p.window),
        pipeline_name=name,
        db_name=f"{name}.duckdb",
        refresh=None,
        incremental=True,
    )


def _ten_days():
    return [{"id": i, "ts": f"2024-01-{i:02d}T00:00:00Z", "value": 1} for i in range(1, 11)]


def test_backfill_chunked_equals_single_window(pipelines_dir, monkeypatch):
    from datetime import date

    from dlt_gcp_demo.dlt.base import LoadWindow

    monkeypatch.setitem(registry.REGISTRY, "e2e_bf", _windowed_spec("e2e_bf", _ten_days()))
    window = LoadWindow(date(2024, 1, 1), date(2024, 1, 10))
    result = registry.run_backfill("e2e_bf", window, chunk_days=3)
    # 10 days / 3 -> 4 chunks (3+3+3+1), loading all 10 rows exactly once
    assert result.chunks_planned == 4
    assert result.chunks_succeeded == 4
    assert result.chunks_failed == 0
    assert result.total_rows == 10
    assert _count("e2e_bf", "events") == 10
    assert _stored_cursor("e2e_bf", "last_ts") == "2024-01-10T00:00:00Z"


def test_backfill_rerun_is_idempotent(pipelines_dir, monkeypatch):
    from datetime import date

    from dlt_gcp_demo.dlt.base import LoadWindow

    monkeypatch.setitem(registry.REGISTRY, "e2e_bf_idem", _windowed_spec("e2e_bf_idem", _ten_days()))
    window = LoadWindow(date(2024, 1, 1), date(2024, 1, 10))
    registry.run_backfill("e2e_bf_idem", window, chunk_days=4)
    registry.run_backfill("e2e_bf_idem", window, chunk_days=4)  # re-run
    assert _count("e2e_bf_idem", "events") == 10  # merge: no duplicates


def test_backfill_order_insensitive(pipelines_dir, monkeypatch):
    # chunks run in reverse order (as a distributed/out-of-order dispatch might) -> same final
    # state: all rows loaded once, cursor at the global max (never regressed by an older chunk).
    from datetime import date

    from dlt_gcp_demo.dlt.base import LoadWindow, chunk_window

    monkeypatch.setitem(registry.REGISTRY, "e2e_bf_ord", _windowed_spec("e2e_bf_ord", _ten_days()))
    chunks = chunk_window(LoadWindow(date(2024, 1, 1), date(2024, 1, 10)), 3)
    for chunk in reversed(chunks):
        registry.run_pipeline("e2e_bf_ord", RunParams(window=chunk))
    assert _count("e2e_bf_ord", "events") == 10
    assert _stored_cursor("e2e_bf_ord", "last_ts") == "2024-01-10T00:00:00Z"


def test_backfill_non_incremental_rejected(pipelines_dir, monkeypatch):
    from datetime import date

    from dlt_gcp_demo.dlt.base import LoadWindow

    monkeypatch.setitem(registry.REGISTRY, "e2e_bf_ref", _make_spec("e2e_bf_ref", [{"id": 1}]))  # incremental=False
    with pytest.raises(registry.NotBackfillableError):
        registry.run_backfill("e2e_bf_ref", LoadWindow(date(2024, 1, 1), date(2024, 1, 5)))


def _parallel_incremental_spec(name: str):
    """Two independent incremental merge resources, both parallelized, each with its own cursor.

    Validates that dlt.current.resource_state() stays correctly scoped per-resource when the
    resources extract concurrently (parallelized=True) — i.e. cursors don't cross-contaminate.
    """
    rows_a = [{"id": f"a{i}", "ts": f"2024-01-{i:02d}T00:00:00Z"} for i in range(1, 6)]  # Jan 1..5
    rows_b = [{"id": f"b{i}", "ts": f"2024-02-{i:02d}T00:00:00Z"} for i in range(1, 4)]  # Feb 1..3

    def _res(rows, key):
        def gen(window=None):
            yield from incremental_rows(
                lambda start, end: iter([r for r in rows if start <= parse_datetime(r["ts"]) <= end]),
                cursor_from_row=lambda r: r["ts"],
                default_start=parse_datetime("2024-01-01"),
                window=window,
                state_key=key,
            )

        return gen

    a = dlt.resource(_res(rows_a, "cursor_a"), name="a", write_disposition="merge", primary_key="id", parallelized=True)
    b = dlt.resource(_res(rows_b, "cursor_b"), name="b", write_disposition="merge", primary_key="id", parallelized=True)

    @dlt.source
    def src(window=None):
        yield a
        yield b

    return PipelineSpec(
        name=name,
        description="parallel incremental test",
        source=lambda p: src(window=p.window),
        pipeline_name=name,
        db_name=f"{name}.duckdb",
        refresh=None,
        incremental=True,
    )


def test_parallelized_incremental_resources_track_cursors_independently(pipelines_dir, monkeypatch):
    monkeypatch.setitem(registry.REGISTRY, "e2e_par", _parallel_incremental_spec("e2e_par"))
    result = registry.run_pipeline("e2e_par")
    assert result.row_counts == {"a": 5, "b": 3}  # both parallel resources loaded fully
    assert _count("e2e_par", "a") == 5
    assert _count("e2e_par", "b") == 3
    # each cursor advanced to its OWN resource's max — not swapped or cross-contaminated
    assert _stored_cursor("e2e_par", "cursor_a") == "2024-01-05T00:00:00Z"
    assert _stored_cursor("e2e_par", "cursor_b") == "2024-02-03T00:00:00Z"


def test_parallelize_flag_controls_source_parallelization(pipelines_dir, monkeypatch):
    # The central policy: _build_source calls source.parallelize() iff spec.parallelize is on.
    from unittest.mock import MagicMock

    from dlt_gcp_demo.dlt.base import RunParams as RP

    for flag, expect_called in [(True, True), (False, False)]:
        fake_source = MagicMock()
        fake_source.parallelize.return_value = fake_source
        spec = _make_spec("e2e_par_flag", [{"id": 1}], parallelize=flag)
        object.__setattr__(spec, "source", lambda p: fake_source)  # spec is frozen
        registry._build_source(spec, RP())
        assert fake_source.parallelize.called is expect_called


def test_parallelize_false_still_loads_correctly(pipelines_dir, monkeypatch):
    # a sequential (parallelize=False) pipeline loads the same data
    spec = _make_spec("e2e_seq", [{"id": 1}, {"id": 2}], parallelize=False)
    monkeypatch.setitem(registry.REGISTRY, "e2e_seq", spec)
    result = registry.run_pipeline("e2e_seq")
    assert result.row_counts == {"items": 2}
    assert _count("e2e_seq", "items") == 2
