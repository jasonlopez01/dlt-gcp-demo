"""Shared HTTP seam for pipeline sources, backed by dlt's retrying requests Client.

`request_json` is the ONE place in the repo that touches dlt's HTTP client, so the extraction
layer stays engine-agnostic: sources call this seam and only write their pagination shape, and
swapping the engine later means rewriting this module, not the sources. The contract:

- connection errors, timeouts, and 5xx responses retry with exponential backoff,
- 429 responses wait out the server's Retry-After (integer or HTTP-date), capped at
  MAX_RETRY_DELAY,
- other 4xx responses raise immediately (they won't succeed on retry),
- an optional `retry_condition` predicate can retry on the *response body* (e.g. Shopify's
  THROTTLED GraphQL errors inside a 200); when its attempts run out, the last response's body
  is returned and the caller decides what to raise.

Everything is configured with explicit constructor args, NOT dlt's toml/env config: dlt injects
RuntimeConfiguration into unspecified Client args at import time, so passing every knob keeps
retry behavior in this file and out of the dlt config system (which this project doesn't use).
"""

from collections.abc import Callable
from typing import Any

import requests
from dlt.sources.helpers.requests import Client

DEFAULT_TIMEOUT = 60  # seconds per request
DEFAULT_MAX_ATTEMPTS = 5  # total tries per request (connection errors, 5xx, 429, predicate hits)
BACKOFF_FACTOR = 2  # exponential backoff between attempts: 2, 4, 8, ... seconds
MAX_RETRY_DELAY = 30  # cap any single wait, including a server-provided Retry-After

# Retry predicate: sees (response, exception) after each attempt; True retries the request.
RetryPredicate = Callable[[requests.Response | None, BaseException | None], bool]

# One Client per (max_attempts, retry_condition) so sessions/pools are reused across requests
# (a Client's retry policy is fixed at construction; distinct budgets need distinct clients).
# Keyed on the predicate's identity, so pass a stable module-level function (as sources do), NOT a
# per-call lambda — a fresh callable each call would defeat pooling and grow this dict unbounded.
_clients: dict[tuple[int, RetryPredicate | None], Client] = {}


def _client(max_attempts: int, retry_condition: RetryPredicate | None) -> Client:
    key = (max_attempts, retry_condition)
    if key not in _clients:
        _clients[key] = Client(
            request_timeout=DEFAULT_TIMEOUT,
            raise_for_status=True,  # non-retryable statuses raise HTTPError after the retry loop
            request_max_attempts=max_attempts,
            retry_condition=retry_condition,
            request_backoff_factor=BACKOFF_FACTOR,
            request_max_retry_delay=MAX_RETRY_DELAY,
            respect_retry_after_header=True,
        )
    return _clients[key]


def request_json(
    method: str,
    url: str,
    *,
    params: dict | None = None,
    json: dict | None = None,
    headers: dict | None = None,
    timeout: int = DEFAULT_TIMEOUT,
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
    retry_condition: RetryPredicate | None = None,
) -> Any:
    """Issue an HTTP request and return the decoded JSON body, retrying transient failures.

    max_attempts: total tries per request, shared by connection errors, 5xx, 429, and
    `retry_condition` hits. Raise it for endpoints with a known-high failure/throttle rate.

    Raises requests.HTTPError on a non-retryable status or when the attempts are exhausted on an
    error status. If `retry_condition` exhausts the attempts on an OK response, the last body is
    returned for the caller to inspect.
    """
    resp = _client(max_attempts, retry_condition).request(
        method, url, params=params, json=json, headers=headers, timeout=timeout
    )
    return resp.json()
