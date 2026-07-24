"""demo-data-api pipelines: authenticated GCP→GCP ingestion + producer-error stress tests.

The demo-data-api is another Cloud Run service behind IAM. We authenticate service-to-service with a
Google-signed OIDC identity token (audience = the service URL) minted by
`utils.gcp_auth.get_identity_token`, impersonating a service account locally, ADC when deployed. The
caller's identity needs `roles/run.invoker` on the service.

Three pipelines:
- `demo_api` — users/orders/products, incremental by `updated_at` (merge on `id`). The real
  GCP→GCP ingestion demo. The API filters by `updated_since` (a lower bound only; no upper bound, so
  a backfill window's `end` isn't enforced server-side) and paginates by `limit`/`offset`.
- `demo_api_flaky` — hits `/flaky` (501 ~50%) through the shared client's 5xx retry+backoff,
  appending 100 rows per run; post-load validation asserts exactly 100 rows normalized. Over N
  successful runs the table holds 100*N rows — eventual consistency under flakiness.
- `demo_api_limited` — hits `/limited` (10 rows/page, 429 + Retry-After), paginating while the
  shared client honors the rate limit; post-load validation asserts the full requested count.
"""

import math
from collections.abc import Iterator
from datetime import datetime

import dlt
from dlt.common.exceptions import TerminalValueError

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.config.gcp_env import GCP_ENV_DATA
from dlt_gcp_demo.config.logging_config import get_logger
from dlt_gcp_demo.dlt.base import LoadWindow, PipelineSpec, incremental_rows, parse_datetime
from dlt_gcp_demo.dlt.http_client import request_json
from dlt_gcp_demo.utils.gcp_auth.service_account import get_identity_token

logger = get_logger(__name__)

API_PREFIX = "/api/v1"
PAGE_LIMIT = 1000  # max the list endpoints allow
INITIAL_SINCE = "2020-01-01T00:00:00Z"  # cursor start on the first incremental run
LOOKBACK_DAYS = 1  # re-scan the last day each run for late updates

# Stress-test knobs (fixed request sizes so the validations can assert an exact per-run count).
FLAKY_RESOURCE = "users"
FLAKY_REQUEST_ROWS = 100
MAX_FLAKY_RETRIES = 8  # 50% failure => P(all fail) ~ 0.4%
LIMITED_RESOURCE = "users"
LIMITED_REQUEST_ROWS = 50  # /limited serves 10 rows/page @ 1 req/5s => ~5 pages, ~25s
LIMITED_ROWS_PER_PAGE = 10


# ── auth + HTTP ──


def _base_url() -> str:
    """The demo-data-api base URL (also the ID-token audience)."""
    if not APP_CONFIG.DEMO_API_BASE_URL:
        # terminal: config error, not retryable (see registry._is_retryable)
        raise TerminalValueError("DEMO_API_BASE_URL is not set — configure the demo-data-api service URL.")
    return APP_CONFIG.DEMO_API_BASE_URL


def _invoker_sa() -> str | None:
    """SA to impersonate for the ID token: locally BIGQUERY_SERVICE_ACCOUNT, None (ADC) when deployed."""
    return None if GCP_ENV_DATA.IS_DEPLOYED else APP_CONFIG.BIGQUERY_SERVICE_ACCOUNT


def _auth_headers() -> dict:
    """Bearer header with a service-account OIDC token for the service (get_identity_token is cached)."""
    token = get_identity_token(target_audience=_base_url(), target_service_account=_invoker_sa())
    return {"Authorization": f"Bearer {token}"}


def _url(path: str) -> str:
    return f"{_base_url()}{API_PREFIX}{path}"


# ── demo_api: users/orders/products (incremental by updated_at) ──


def _fetch_since(resource: str, start_dt: datetime, _end_dt: datetime) -> Iterator[dict]:
    """Page through a list endpoint with limit/offset, filtered by `updated_since` = start.

    The API has no upper-bound filter, so the window end isn't enforced server-side (harmless:
    `merge` on id keeps any extra recent rows idempotent).
    """
    updated_since = start_dt.isoformat()
    offset = 0
    while True:
        rows = request_json(
            "GET",
            _url(f"/{resource}"),
            params={"limit": PAGE_LIMIT, "offset": offset, "updated_since": updated_since},
            headers=_auth_headers(),
        )
        yield from rows
        if len(rows) < PAGE_LIMIT:
            return
        offset += PAGE_LIMIT


def _incremental(resource: str, window: LoadWindow | None) -> Iterator[dict]:
    """Incrementally load a resource: the shared loop resumes from the `updated_at` cursor."""
    yield from incremental_rows(
        lambda start, end: _fetch_since(resource, start, end),
        cursor_from_row=lambda r: r.get("updated_at") or r.get("created_at"),
        default_start=parse_datetime(INITIAL_SINCE),
        lookback_days=LOOKBACK_DAYS,
        window=window,
        state_key="last_updated_at",
    )


@dlt.resource(name="users", write_disposition="merge", primary_key="id", parallelized=True)
def users(window: LoadWindow | None = None) -> Iterator[dict]:
    yield from _incremental("users", window)


@dlt.resource(name="orders", write_disposition="merge", primary_key="id", parallelized=True)
def orders(window: LoadWindow | None = None) -> Iterator[dict]:
    yield from _incremental("orders", window)


@dlt.resource(name="products", write_disposition="merge", primary_key="id", parallelized=True)
def products(window: LoadWindow | None = None) -> Iterator[dict]:
    yield from _incremental("products", window)


@dlt.source
def demo_api_source(window: LoadWindow | None = None):
    yield users(window=window)
    yield orders(window=window)
    yield products(window=window)


demo_api_pipeline = PipelineSpec(
    name="demo_api",
    description="demo-data-api users, orders & products via authenticated GCP→GCP calls (incremental)",
    source=lambda p: demo_api_source(window=p.window),
    pipeline_name="demo_api",
    db_name="demo_api.duckdb",
    refresh=None,  # incremental: preserve the updated_at cursor + existing rows across runs
    incremental=True,  # timestamp cursor; backfillable via --start (mapped to updated_since)
)


# ── demo_api_flaky: transient-error stress (request-level retry + backoff) ──


@dlt.resource(name=f"flaky_{FLAKY_RESOURCE}", write_disposition="append")
def flaky_resource() -> Iterator[dict]:
    # append (not replace): each run accumulates, so N runs against the 50%-failing endpoint should
    # land exactly FLAKY_REQUEST_ROWS * N rows — the eventual-consistency-under-flakiness invariant.
    # The shared client retries the endpoint's intentional 5xx failures with backoff.
    yield from request_json(
        "POST",
        _url("/flaky"),
        json={"resource": FLAKY_RESOURCE, "rows": FLAKY_REQUEST_ROWS},
        headers=_auth_headers(),
        max_attempts=MAX_FLAKY_RETRIES,
    )


@dlt.source
def demo_api_flaky_source():
    yield flaky_resource()


def _expect_rows(row_counts: dict[str, int], table: str, expected: int) -> None:
    """Post-load validation: this run must have loaded exactly `expected` rows for `table`."""
    actual = row_counts.get(table, 0)
    if actual != expected:
        raise ValueError(f"{table}: expected {expected} rows this load, got {actual}")
    logger.info("count check passed", table=table, expected=expected, actual=actual)


def _validate_flaky(pipeline: dlt.Pipeline, row_counts: dict[str, int]) -> None:
    _expect_rows(row_counts, f"flaky_{FLAKY_RESOURCE}", FLAKY_REQUEST_ROWS)


demo_api_flaky_pipeline = PipelineSpec(
    name="demo_api_flaky",
    description="Stress test: demo-data-api /flaky (501 ~50%) with retry+backoff; appends 100 rows/run",
    source=lambda p: demo_api_flaky_source(),
    pipeline_name="demo_api_flaky",
    db_name="demo_api_flaky.duckdb",
    refresh=None,  # append: accumulate across runs (100*N rows after N runs); don't drop the table
    validate_fn=_validate_flaky,
)


# ── demo_api_limited: rate-limit stress (paginate + honor 429 Retry-After) ──


def _fetch_limited(resource: str, rows: int) -> Iterator[dict]:
    """Paginate /limited (10 rows/page); the shared client sleeps out 429 Retry-After per page."""
    total_pages = math.ceil(rows / LIMITED_ROWS_PER_PAGE)
    for page in range(1, total_pages + 1):
        body = request_json(
            "POST",
            _url("/limited"),
            json={"resource": resource, "rows": rows, "page": page},
            headers=_auth_headers(),
        )
        yield from body["data"]
        if not body["has_next_page"]:
            return


@dlt.resource(name=f"limited_{LIMITED_RESOURCE}", write_disposition="replace")
def limited_resource() -> Iterator[dict]:
    yield from _fetch_limited(LIMITED_RESOURCE, LIMITED_REQUEST_ROWS)


@dlt.source
def demo_api_limited_source():
    yield limited_resource()


def _validate_limited(pipeline: dlt.Pipeline, row_counts: dict[str, int]) -> None:
    _expect_rows(row_counts, f"limited_{LIMITED_RESOURCE}", LIMITED_REQUEST_ROWS)


demo_api_limited_pipeline = PipelineSpec(
    name="demo_api_limited",
    description="Stress test: demo-data-api /limited (10/page, 429 + Retry-After) with paginated backoff",
    source=lambda p: demo_api_limited_source(),
    pipeline_name="demo_api_limited",
    db_name="demo_api_limited.duckdb",
    refresh="drop_resources",  # fresh sample each run
    validate_fn=_validate_limited,
)
