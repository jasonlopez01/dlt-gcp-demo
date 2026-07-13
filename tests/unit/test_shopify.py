"""Unit tests for the Shopify GraphQL throttle handling (mocked, no network)."""

from unittest.mock import MagicMock, patch

import pytest

from dlt_gcp_demo.dlt import shopify


def _resp(status: int = 200, body: dict | None = None) -> MagicMock:
    r = MagicMock()
    r.status_code = status
    r.json.return_value = body or {}
    return r


def _throttled_body() -> dict:
    return {"errors": [{"message": "Throttled", "extensions": {"code": "THROTTLED"}}]}


# ── the retry predicate the shared client runs after every attempt ──


def test_predicate_matches_throttled_200():
    assert shopify._retry_throttled(_resp(body=_throttled_body()), None) is True


def test_predicate_ignores_other_graphql_errors():
    body = {"errors": [{"message": "syntax error", "extensions": {"code": "GRAPHQL_PARSE_FAILED"}}]}
    assert shopify._retry_throttled(_resp(body=body), None) is False


def test_predicate_ignores_clean_bodies_non_200_and_exceptions():
    assert shopify._retry_throttled(_resp(body={"data": {}}), None) is False
    assert shopify._retry_throttled(_resp(status=502, body=_throttled_body()), None) is False
    assert shopify._retry_throttled(None, RuntimeError("transport blew up")) is False


def test_predicate_tolerates_non_json_bodies():
    r = MagicMock()
    r.status_code = 200
    r.json.side_effect = ValueError("not json")
    assert shopify._retry_throttled(r, None) is False


# ── _graphql: wiring + failure semantics on top of the seam ──


def test_graphql_passes_throttle_retry_knobs():
    with (
        patch.object(shopify, "_token", return_value="tok"),
        patch.object(shopify, "_store_domain", return_value="x.myshopify.com"),
        patch.object(shopify, "request_json", return_value={"data": {"orders": {}}}) as req,
    ):
        out = shopify._graphql("query {}", {"first": 1})
    assert out == {"data": {"orders": {}}}
    assert req.call_args.kwargs["max_attempts"] == shopify.MAX_THROTTLE_RETRIES
    assert req.call_args.kwargs["retry_condition"] is shopify._retry_throttled


def test_graphql_raises_on_errors_including_exhausted_throttle():
    # non-throttled errors raise immediately; an exhausted throttle returns the THROTTLED body
    # from the seam, and the same check raises it, so exhaustion still fails loudly
    for body in ({"errors": [{"message": "bad query"}]}, _throttled_body()):
        with (
            patch.object(shopify, "_token", return_value="tok"),
            patch.object(shopify, "_store_domain", return_value="x.myshopify.com"),
            patch.object(shopify, "request_json", return_value=body),
        ):
            with pytest.raises(RuntimeError, match="Shopify GraphQL errors"):
                shopify._graphql("query {}", {"first": 1})
