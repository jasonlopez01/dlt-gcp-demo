"""Unit tests for the backfill window primitives and the CLI/API backfill gate."""

from datetime import UTC, date, datetime, time, timedelta
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient
from typer.testing import CliRunner

from dlt_gcp_demo.dlt import marketstack, shopify
from dlt_gcp_demo.dlt.base import LoadWindow, parse_window, resolve_load_window
from dlt_gcp_demo.main_api import app as api_app
from dlt_gcp_demo.main_cli import app as cli_app

runner = CliRunner()
client = TestClient(api_app)


########################################################
# Test parse_window
########################################################


def test_parse_window_none_is_scheduled_mode():
    assert parse_window(None, None) is None


def test_parse_window_date_only_start():
    win = parse_window("2024-01-01", None)
    assert win == LoadWindow(date(2024, 1, 1), None)


def test_parse_window_timestamps_truncate_to_dates():
    # windows are whole days: an ISO timestamp is accepted but truncated to its UTC date
    win = parse_window("2024-06-01T06:00:00Z", "2024-06-02T23:00:00Z")
    assert win == LoadWindow(date(2024, 6, 1), date(2024, 6, 2))


def test_parse_window_end_without_start_rejected():
    with pytest.raises(ValueError, match="start is required"):
        parse_window(None, "2024-01-01")


def test_parse_window_end_before_start_rejected():
    with pytest.raises(ValueError, match="on or after"):
        parse_window("2024-02-01", "2024-01-01")


########################################################
# Test resolve_load_window
########################################################

DEFAULT_END = datetime(2026, 6, 14, tzinfo=UTC)
DEFAULT_START = DEFAULT_END - timedelta(days=30)


def test_resolve_explicit_window_bypasses_cursor_and_lookback():
    win = LoadWindow(date(2024, 1, 1), date(2024, 3, 1))
    start, end = resolve_load_window(
        cursor=datetime(2026, 6, 10, tzinfo=UTC),
        lookback_days=3,
        default_start=DEFAULT_START,
        default_end=DEFAULT_END,
        window=win,
    )
    assert start == datetime(2024, 1, 1, tzinfo=UTC)
    # the end date is inclusive: the resolved instant covers the whole named day
    assert end == datetime.combine(date(2024, 3, 1), time.max, tzinfo=UTC)
    assert end.date() == date(2024, 3, 1)


def test_resolve_explicit_window_open_end_uses_default_end():
    win = LoadWindow(date(2024, 1, 1), None)
    start, end = resolve_load_window(
        cursor=None, lookback_days=3, default_start=DEFAULT_START, default_end=DEFAULT_END, window=win
    )
    assert (start, end) == (datetime(2024, 1, 1, tzinfo=UTC), DEFAULT_END)


def test_resolve_cursor_applies_lookback_clamped_to_default_start():
    cursor = datetime(2026, 6, 10, tzinfo=UTC)
    start, end = resolve_load_window(
        cursor=cursor, lookback_days=3, default_start=DEFAULT_START, default_end=DEFAULT_END, window=None
    )
    assert (start, end) == (cursor - timedelta(days=3), DEFAULT_END)


def test_resolve_cursor_lookback_cannot_predate_backfill_start():
    cursor = DEFAULT_START + timedelta(days=1)
    start, _ = resolve_load_window(
        cursor=cursor, lookback_days=30, default_start=DEFAULT_START, default_end=DEFAULT_END, window=None
    )
    assert start == DEFAULT_START


def test_resolve_first_run_uses_full_default_window():
    start, end = resolve_load_window(
        cursor=None, lookback_days=3, default_start=DEFAULT_START, default_end=DEFAULT_END, window=None
    )
    assert (start, end) == (DEFAULT_START, DEFAULT_END)


########################################################
# Test CLI/API backfill gate: reference pipelines reject a window (no network hit — raised before the load)
########################################################


def test_cli_backfill_on_reference_pipeline_rejected():
    result = runner.invoke(cli_app, ["run", "pokemon", "--start", "2024-01-01"])
    assert result.exit_code != 0
    assert "not backfillable" in result.output.lower()


def test_cli_bad_window_rejected():
    result = runner.invoke(cli_app, ["run", "stocks", "--end", "2024-01-01"])
    assert result.exit_code != 0
    assert "start is required" in result.output.lower()


def test_api_backfill_on_reference_pipeline_returns_422():
    response = client.post("/api/pipelines/pokemon/runs", params={"start": "2024-01-01"})
    assert response.status_code == 422
    assert "not backfillable" in response.json()["detail"].lower()


# ── --resource selection: unknown resource is rejected before the load (no network) ──


def test_cli_unknown_resource_rejected():
    result = runner.invoke(cli_app, ["run", "demo_api", "--resource", "bogus"])
    assert result.exit_code != 0
    assert "no resource" in result.output.lower()


def test_api_unknown_resource_returns_422():
    response = client.post("/api/pipelines/demo_api/runs", params={"resource": "bogus"})
    assert response.status_code == 422
    assert "no resource" in response.json()["detail"].lower()


########################################################
# Test the crux: a backfill over OLD data must not regress a newer stored cursor.
# `incremental_rows` seeds its max tracker from the existing cursor and only advances via max(...),
# so an old backfill leaves the stored cursor untouched. These mock resource state + the network
# fetch to assert that property directly (the one bug that would quietly corrupt state).
########################################################


def test_marketstack_backfill_does_not_regress_newer_cursor():
    state = {"last_date": "2026-07-01"}  # a newer scheduled cursor already in place
    old_records = [{"symbol": "AAPL", "date": "2024-01-02"}]
    window = LoadWindow(date(2024, 1, 1), date(2024, 1, 5))
    with (
        patch("dlt.current.resource_state", return_value=state),
        patch.object(marketstack, "_fetch_paginated", return_value=iter(old_records)),
    ):
        rows = list(marketstack._incremental_by_date("eod", 30, marketstack._clean_eod, window))
    assert [r["date"] for r in rows] == ["2024-01-02"]  # the old window was loaded
    assert state["last_date"] == "2026-07-01"  # cursor NOT rewound to the backfill window


def test_shopify_backfill_does_not_regress_newer_cursor():
    state = {"last_updated_at": "2026-07-01T00:00:00Z"}  # newer scheduled cursor (ISO timestamp)
    node = {
        "id": "gid://shopify/Order/1",
        "name": "#1001",
        "createdAt": "2024-01-02T00:00:00Z",
        "updatedAt": "2024-01-02T00:00:00Z",
        "displayFinancialStatus": "PAID",
        "displayFulfillmentStatus": "FULFILLED",
        "currentTotalPriceSet": {"shopMoney": {"amount": "1.00", "currencyCode": "USD"}},
        "customer": {"id": "gid://shopify/Customer/1"},
        "lineItems": {"edges": []},
    }
    body = {"data": {"orders": {"edges": [{"node": node}], "pageInfo": {"hasNextPage": False, "endCursor": None}}}}
    window = LoadWindow(date(2024, 1, 1), date(2024, 1, 5))
    with (
        patch("dlt.current.resource_state", return_value=state),
        patch.object(shopify, "_graphql", return_value=body),
    ):
        rows = list(shopify._load_connection(shopify.ORDERS_QUERY, "orders", shopify._clean_order, window))
    assert [r["updated_at"] for r in rows] == ["2024-01-02T00:00:00Z"]  # the old window was loaded
    assert state["last_updated_at"] == "2026-07-01T00:00:00Z"  # cursor NOT rewound


########################################################
# Test chunk_window (splitting a backfill window into sub-windows)
########################################################


def test_chunk_window_splits_inclusive():
    from dlt_gcp_demo.dlt.base import chunk_window

    chunks = chunk_window(LoadWindow(date(2024, 1, 1), date(2024, 1, 20)), 7)
    assert [(c.start, c.end) for c in chunks] == [
        (date(2024, 1, 1), date(2024, 1, 7)),
        (date(2024, 1, 8), date(2024, 1, 14)),
        (date(2024, 1, 15), date(2024, 1, 20)),  # remainder chunk
    ]


def test_chunk_window_single_when_fits_or_off():
    from dlt_gcp_demo.dlt.base import chunk_window

    w = LoadWindow(date(2024, 1, 1), date(2024, 1, 5))
    assert chunk_window(w, 7) == [w]  # span already fits one chunk
    assert chunk_window(w, 0) == [w]  # chunking off
    assert chunk_window(w, -1) == [w]
    open_w = LoadWindow(date(2024, 1, 1), None)
    assert chunk_window(open_w, 7) == [open_w]  # open end can't be split
    day = LoadWindow(date(2024, 1, 1), date(2024, 1, 1))
    assert chunk_window(day, 7) == [day]  # single day


########################################################
# Test API POST /backfills (Cloud Tasks fan-out; enqueue mocked)
########################################################


def test_api_backfill_disabled_returns_503():
    # local.env has no CLOUD_TASKS_QUEUE, so the endpoint is disabled
    resp = client.post("/api/pipelines/weather_history/backfills", params={"start": "2024-01-01", "end": "2024-01-10"})
    assert resp.status_code == 503


def _enable_tasks(monkeypatch):
    from dlt_gcp_demo.config.app_config import APP_CONFIG

    monkeypatch.setattr(APP_CONFIG, "CLOUD_TASKS_QUEUE", "dlt-backfill")
    monkeypatch.setattr(APP_CONFIG, "CLOUD_TASKS_LOCATION", "us-west1")


def test_api_backfill_enqueues_one_task_per_chunk(monkeypatch):
    _enable_tasks(monkeypatch)
    with patch("dlt_gcp_demo.api.pipelines.enqueue_http_task") as enq:
        resp = client.post(
            "/api/pipelines/weather_history/backfills",
            params={"start": "2024-01-01", "end": "2024-01-20", "chunk_days": 7},
        )
    assert resp.status_code == 202
    body = resp.json()
    assert body["chunks_enqueued"] == 3 and body["chunk_days"] == 7 and body["queue"] == "dlt-backfill"
    assert enq.call_count == 3  # one task per chunk
    urls = [c.args[0] for c in enq.call_args_list]
    assert all("/api/pipelines/weather_history/runs?" in u for u in urls)
    assert "start=2024-01-01" in urls[0] and "end=2024-01-07" in urls[0]


def test_api_backfill_unknown_pipeline_404(monkeypatch):
    _enable_tasks(monkeypatch)
    resp = client.post("/api/pipelines/does-not-exist/backfills", params={"start": "2024-01-01"})
    assert resp.status_code == 404


def test_api_backfill_non_incremental_422(monkeypatch):
    _enable_tasks(monkeypatch)
    resp = client.post("/api/pipelines/pokemon/backfills", params={"start": "2024-01-01"})
    assert resp.status_code == 422
    assert "not backfillable" in resp.json()["detail"].lower()
