"""Unit tests for the demo-data-api client resilience logic (mocked HTTP — no network / GCP)."""

from unittest.mock import MagicMock, patch

import pytest
import requests

from dlt_gcp_demo.dlt import demo_api


def _resp(status: int, *, payload=None, headers=None) -> MagicMock:
    """Build a fake requests.Response. 4xx/5xx raise HTTPError from raise_for_status()."""
    r = MagicMock()
    r.status_code = status
    r.headers = headers or {}
    if status >= 400:
        err = requests.HTTPError(f"HTTP {status}")
        err.response = MagicMock(status_code=status)
        r.raise_for_status.side_effect = err
    else:
        r.raise_for_status.return_value = None
        r.json.return_value = payload
    return r


# ── flaky: request-level retry on 5xx ──


def test_post_flaky_retries_5xx_then_succeeds():
    responses = [_resp(501), _resp(501), _resp(200, payload=[{"id": "1"}, {"id": "2"}])]
    with (
        patch("time.sleep"),  # neutralize tenacity backoff waits
        patch.object(demo_api, "_auth_headers", return_value={}),
        patch.object(demo_api.requests, "post", side_effect=responses) as post,
    ):
        out = demo_api._post_flaky("users", 2)
    assert out == [{"id": "1"}, {"id": "2"}]
    assert post.call_count == 3  # two failures, then success


def test_post_flaky_gives_up_after_max_retries():
    with (
        patch("time.sleep"),
        patch.object(demo_api, "_auth_headers", return_value={}),
        patch.object(demo_api.requests, "post", side_effect=lambda *a, **k: _resp(501)) as post,
    ):
        with pytest.raises(requests.HTTPError):
            demo_api._post_flaky("users", 2)
    assert post.call_count == demo_api.MAX_FLAKY_RETRIES


# ── limited: paginate + honor 429 Retry-After ──


def test_fetch_limited_paginates_and_waits_on_429():
    # rows=50 -> 5 pages of 10. Inject one 429 (with Retry-After) before page 1.
    pages = []
    for p in range(1, 6):
        data = [{"id": f"{p}-{i}"} for i in range(demo_api.LIMITED_ROWS_PER_PAGE)]
        pages.append(_resp(200, payload={"data": data, "has_next_page": p < 5}))
    responses = [_resp(429, headers={"Retry-After": "1"}), *pages]

    with (
        patch("time.sleep") as sleep,
        patch.object(demo_api, "_auth_headers", return_value={}),
        patch.object(demo_api.requests, "post", side_effect=responses) as post,
    ):
        out = demo_api._fetch_limited("users", 50)

    assert len(out) == 50  # all pages collected
    assert post.call_count == 6  # 1 rate-limited + 5 successful pages
    sleep.assert_called_once_with(1)  # honored the Retry-After


# ── per-run count validation ──


def _fake_pipeline(count: int) -> MagicMock:
    client = MagicMock()
    client.make_qualified_table_name.side_effect = lambda t: t
    client.execute_sql.return_value = [[count]]
    cm = MagicMock()
    cm.__enter__.return_value = client
    cm.__exit__.return_value = False
    pipeline = MagicMock()
    pipeline.sql_client.return_value = cm
    return pipeline


def test_validate_count_passes_on_exact_match():
    demo_api._validate_count(_fake_pipeline(5), "flaky_users", 5)  # no raise


def test_validate_count_raises_on_mismatch():
    with pytest.raises(ValueError, match="expected 5 rows, loaded 3"):
        demo_api._validate_count(_fake_pipeline(3), "flaky_users", 5)


def test_validate_latest_load_passes_on_exact_match():
    demo_api._validate_latest_load(_fake_pipeline(100), "flaky_users", 100)  # no raise


def test_validate_latest_load_raises_on_mismatch():
    with pytest.raises(ValueError, match="latest load expected 100 rows, got 97"):
        demo_api._validate_latest_load(_fake_pipeline(97), "flaky_users", 100)
