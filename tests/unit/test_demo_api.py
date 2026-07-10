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


def test_gate_flaky_passes_on_exact_count():
    demo_api._validate_flaky({"flaky_users": demo_api.FLAKY_REQUEST_ROWS})  # no raise


def test_gate_flaky_raises_on_short_batch():
    with pytest.raises(ValueError, match="expected 100 rows this load, got 97"):
        demo_api._validate_flaky({"flaky_users": 97})


def test_gate_limited_passes_on_exact_count():
    demo_api._validate_limited({"limited_users": demo_api.LIMITED_REQUEST_ROWS})  # no raise


def test_gate_limited_raises_on_missing_table():
    # table absent from the batch (0 rows normalized) is rejected too
    with pytest.raises(ValueError, match="expected 50 rows this load, got 0"):
        demo_api._validate_limited({})
