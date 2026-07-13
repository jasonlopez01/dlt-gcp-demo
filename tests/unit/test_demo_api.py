"""Unit tests for the demo-data-api source logic (mocked HTTP — no network / GCP).

Transport-level retry/backoff/429 behavior lives in the shared client and is covered by
test_http_client.py; these cover what's left in the source: pagination shape, retry budget
wiring, and the post-load count validations.
"""

from unittest.mock import patch

import pytest

from dlt_gcp_demo.dlt import demo_api

# ── limited: pagination stops on has_next_page ──


def test_fetch_limited_paginates_all_pages():
    pages = [
        {"data": [{"id": f"{p}-{i}"} for i in range(demo_api.LIMITED_ROWS_PER_PAGE)], "has_next_page": p < 5}
        for p in range(1, 6)
    ]
    with patch.object(demo_api, "request_json", side_effect=pages) as req:
        out = list(demo_api._fetch_limited("users", 50))
    assert len(out) == 50  # all pages collected
    assert req.call_count == 5
    assert [c.kwargs["json"]["page"] for c in req.call_args_list] == [1, 2, 3, 4, 5]


def test_fetch_limited_stops_early_when_no_next_page():
    pages = [
        {"data": [{"id": "1-0"}], "has_next_page": True},
        {"data": [{"id": "2-0"}], "has_next_page": False},  # server ends the listing early
    ]
    with patch.object(demo_api, "request_json", side_effect=pages) as req:
        out = list(demo_api._fetch_limited("users", 50))
    assert len(out) == 2
    assert req.call_count == 2


# ── flaky: the request carries the raised retry budget ──


def test_flaky_resource_uses_raised_retry_budget():
    with (
        patch.object(demo_api, "_auth_headers", return_value={}),
        patch.object(demo_api, "request_json", return_value=[{"id": "1"}]) as req,
    ):
        out = list(demo_api.flaky_resource())
    assert out == [{"id": "1"}]
    assert req.call_args.kwargs["max_attempts"] == demo_api.MAX_FLAKY_RETRIES


# ── incremental pagination: offset advances by page, stops on a short page ──


def test_fetch_since_pages_by_offset_until_short_page():
    full_page = [{"id": i} for i in range(demo_api.PAGE_LIMIT)]
    short_page = [{"id": "last"}]
    with (
        patch.object(demo_api, "_auth_headers", return_value={}),
        patch.object(demo_api, "request_json", side_effect=[full_page, short_page]) as req,
    ):
        from datetime import UTC, datetime

        start = datetime(2024, 1, 1, tzinfo=UTC)
        out = list(demo_api._fetch_since("users", start, datetime.now(UTC)))
    assert len(out) == demo_api.PAGE_LIMIT + 1
    offsets = [c.kwargs["params"]["offset"] for c in req.call_args_list]
    assert offsets == [0, demo_api.PAGE_LIMIT]
    assert all(c.kwargs["params"]["updated_since"] == start.isoformat() for c in req.call_args_list)


# ── per-run count validation (post-load) ──


def test_validate_flaky_passes_on_exact_count():
    demo_api._validate_flaky(None, {"flaky_users": demo_api.FLAKY_REQUEST_ROWS})  # no raise


def test_validate_flaky_raises_on_short_batch():
    with pytest.raises(ValueError, match="expected 100 rows this load, got 97"):
        demo_api._validate_flaky(None, {"flaky_users": 97})


def test_validate_limited_passes_on_exact_count():
    demo_api._validate_limited(None, {"limited_users": demo_api.LIMITED_REQUEST_ROWS})  # no raise


def test_validate_limited_raises_on_missing_table():
    # table absent from the run (0 rows normalized) is a failure too
    with pytest.raises(ValueError, match="expected 50 rows this load, got 0"):
        demo_api._validate_limited(None, {})
