"""Contract tests for the shared HTTP seam (`request_json`), backed by dlt's retrying Client.

These patch the transport adapter (below dlt's retry stack) with real Response objects, so the
whole policy runs for real: they pin the seam's contract across dlt upgrades rather than
re-testing dlt's retry mechanics.
"""

import json as jsonlib
from unittest.mock import patch

import pytest
import requests

from dlt_gcp_demo.dlt.http_client import request_json


def _resp(status: int, *, payload=None, headers=None) -> requests.Response:
    """A real requests.Response, as the transport adapter would return it."""
    r = requests.Response()
    r.status_code = status
    if headers:
        r.headers.update(headers)
    r._content = jsonlib.dumps({} if payload is None else payload).encode()
    return r


def _transport(side_effect):
    """Patch the HTTP transport under dlt's retry stack."""
    return patch("requests.adapters.HTTPAdapter.send", side_effect=side_effect)


def test_retries_5xx_then_succeeds():
    with patch("time.sleep") as sleep, _transport([_resp(501), _resp(501), _resp(200, payload=[{"id": "1"}])]) as send:
        out = request_json("POST", "http://x/flaky")
    assert out == [{"id": "1"}]
    assert send.call_count == 3  # two failures, then success
    assert sleep.call_count == 2  # backed off between attempts


def test_gives_up_after_max_attempts():
    with patch("time.sleep"), _transport(lambda *a, **k: _resp(501)) as send:
        with pytest.raises(requests.HTTPError):
            request_json("GET", "http://x/broken", max_attempts=4)
    assert send.call_count == 4


def test_429_waits_retry_after_then_retries():
    responses = [_resp(429, headers={"Retry-After": "7"}), _resp(200, payload={"ok": True})]
    with patch("time.sleep") as sleep, _transport(responses) as send:
        out = request_json("GET", "http://x/limited")
    assert out == {"ok": True}
    assert send.call_count == 2
    sleep.assert_called_once_with(7)  # honored the server's Retry-After


def test_4xx_raises_immediately_without_retry():
    with patch("time.sleep") as sleep, _transport([_resp(404)]) as send:
        with pytest.raises(requests.HTTPError):
            request_json("GET", "http://x/missing")
    assert send.call_count == 1  # a 404 won't succeed on retry
    sleep.assert_not_called()


def test_connection_error_retries_then_succeeds():
    responses = [requests.ConnectionError("reset"), _resp(200, payload={"ok": True})]
    with patch("time.sleep"), _transport(responses) as send:
        out = request_json("GET", "http://x/blip")
    assert out == {"ok": True}
    assert send.call_count == 2


# ── retry_condition: body-level retries on OK responses (the Shopify THROTTLED shape) ──

THROTTLED_BODY = {"errors": [{"extensions": {"code": "THROTTLED"}}]}


def _is_throttled(response, exception) -> bool:
    if response is None or response.status_code != 200:
        return False
    return bool(response.json().get("errors"))


def test_retry_condition_retries_matching_200_bodies():
    responses = [
        _resp(200, payload=THROTTLED_BODY),
        _resp(200, payload=THROTTLED_BODY),
        _resp(200, payload={"data": 1}),
    ]
    with patch("time.sleep") as sleep, _transport(responses) as send:
        out = request_json("POST", "http://x/graphql", retry_condition=_is_throttled)
    assert out == {"data": 1}
    assert send.call_count == 3
    assert sleep.call_count == 2


def test_retry_condition_exhaustion_returns_last_body():
    # the seam's contract: when body-level retries run out on an OK response, the caller gets the
    # last body back and decides what to raise (shopify._graphql raises on the errors it finds)
    with patch("time.sleep"), _transport(lambda *a, **k: _resp(200, payload=THROTTLED_BODY)) as send:
        out = request_json("POST", "http://x/graphql", max_attempts=2, retry_condition=_is_throttled)
    assert out == THROTTLED_BODY
    assert send.call_count == 2
