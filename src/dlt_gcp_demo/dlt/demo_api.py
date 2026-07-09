"""demo-data-api pipelines: authenticated GCP→GCP ingestion + producer-error stress tests.

The demo-data-api is another Cloud Run service behind IAM. We authenticate service-to-service with a
Google-signed OIDC identity token (audience = the service URL) minted by
`utils.gcp_auth.get_identity_token` — impersonating a service account locally, ADC when deployed. The
caller's identity needs `roles/run.invoker` on the service.

Three pipelines:
- `demo_api` — users/orders/products, incremental by `updated_at` (merge on `id`). The real
  GCP→GCP ingestion demo. The API filters by `updated_since` (a lower bound only; no upper bound, so
  `LoadWindow.end` isn't enforced server-side) and paginates by `limit`/`offset`.
- `demo_api_flaky` — hits `/flaky` (501 ~50%) with request-level retry+backoff, appending 100 rows
  per run and validating the latest load landed all 100. Over N runs the table holds 100*N rows —
  the eventual-consistency-under-flakiness invariant. Stress-tests transient producer errors.
- `demo_api_limited` — hits `/limited` (10 rows/page, 429 + Retry-After), paginating and honoring the
  rate limit; validates the full requested count lands. Stress-tests rate-limited producers.
"""

import math
import time
from collections.abc import Iterator
from datetime import UTC, datetime

import dlt
import requests
from dlt.common.exceptions import TerminalValueError
from tenacity import Retrying, retry_if_exception, stop_after_attempt, wait_exponential

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.config.gcp_env import GCP_ENV_DATA
from dlt_gcp_demo.config.logging_config import get_logger
from dlt_gcp_demo.dlt.base import LoadWindow, PipelineSpec, parse_datetime, resolve_load_window
from dlt_gcp_demo.utils.gcp_auth.service_account import get_identity_token

logger = get_logger(__name__)

API_PREFIX = "/api/v1"
PAGE_LIMIT = 1000  # max the list endpoints allow
INITIAL_SINCE = "2020-01-01T00:00:00Z"  # cursor start on the first incremental run

# Stress-test knobs (fixed request sizes so the validate_fns can assert an exact per-run count).
FLAKY_RESOURCE = "users"
FLAKY_REQUEST_ROWS = 100
MAX_FLAKY_RETRIES = 8  # 50% failure => P(all fail) ~ 0.4%
LIMITED_RESOURCE = "users"
LIMITED_REQUEST_ROWS = 50  # /limited serves 10 rows/page @ 1 req/5s => ~5 pages, ~25s
LIMITED_ROWS_PER_PAGE = 10
DEFAULT_RETRY_AFTER = 5  # seconds, if the 429 response omits Retry-After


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


def _is_retryable_status(exc: BaseException) -> bool:
    """Retry transient producer failures: 5xx (the /flaky endpoint returns 501)."""
    return (
        isinstance(exc, requests.HTTPError)
        and exc.response is not None
        and exc.response.status_code >= 500
    )


# ── demo_api: users/orders/products (incremental by updated_at) ──


def _incremental(resource: str, row_limit: int | None, lookback_days: int, window: LoadWindow | None) -> Iterator[dict]:
    """Incrementally load a resource: resume from the `updated_at` cursor (via `updated_since`),
    page through with limit/offset, and yield rows. `merge` on `id` keeps re-fetched rows idempotent.

    The API only supports a lower bound (`updated_since`), so an explicit window's `end` isn't
    enforced server-side. The cursor is tracked as a UTC datetime and only advances (max-based), so a
    past-window backfill never regresses it.
    """
    state = dlt.current.resource_state()
    last_updated = state.get("last_updated_at")
    start_dt, _end_dt = resolve_load_window(
        cursor=parse_datetime(last_updated) if last_updated else None,
        lookback_days=lookback_days,
        default_start=parse_datetime(INITIAL_SINCE),
        default_end=datetime.now(UTC),  # unused downstream: the API has no upper-bound filter
        window=window,
    )
    updated_since = start_dt.isoformat()

    offset = 0
    count = 0
    max_dt = parse_datetime(last_updated) if last_updated else parse_datetime(INITIAL_SINCE)
    while True:
        rows = _get_records(resource, updated_since, offset)
        for row in rows:
            yield row
            cursor = row.get("updated_at") or row.get("created_at")
            if cursor:
                max_dt = max(max_dt, parse_datetime(cursor))
            count += 1
            if row_limit and count >= row_limit:
                state["last_updated_at"] = max_dt.isoformat()
                return
        if len(rows) < PAGE_LIMIT:
            break
        offset += PAGE_LIMIT
    state["last_updated_at"] = max_dt.isoformat()


def _get_records(resource: str, updated_since: str, offset: int) -> list[dict]:
    resp = requests.get(
        _url(f"/{resource}"),
        params={"limit": PAGE_LIMIT, "offset": offset, "updated_since": updated_since},
        headers=_auth_headers(),
        timeout=60,
    )
    resp.raise_for_status()
    return resp.json()


@dlt.resource(name="users", write_disposition="merge", primary_key="id")
def users(row_limit: int | None = None, lookback_days: int = 0, window: LoadWindow | None = None) -> Iterator[dict]:
    yield from _incremental("users", row_limit, lookback_days, window)


@dlt.resource(name="orders", write_disposition="merge", primary_key="id")
def orders(row_limit: int | None = None, lookback_days: int = 0, window: LoadWindow | None = None) -> Iterator[dict]:
    yield from _incremental("orders", row_limit, lookback_days, window)


@dlt.resource(name="products", write_disposition="merge", primary_key="id")
def products(row_limit: int | None = None, lookback_days: int = 0, window: LoadWindow | None = None) -> Iterator[dict]:
    yield from _incremental("products", row_limit, lookback_days, window)


@dlt.source
def demo_api_source(row_limit: int | None = None, lookback_days: int = 0, window: LoadWindow | None = None):
    yield users(row_limit=row_limit, lookback_days=lookback_days, window=window)
    yield orders(row_limit=row_limit, lookback_days=lookback_days, window=window)
    yield products(row_limit=row_limit, lookback_days=lookback_days, window=window)


demo_api_pipeline = PipelineSpec(
    name="demo_api",
    description="demo-data-api users, orders & products via authenticated GCP→GCP calls (incremental)",
    source=lambda p: demo_api_source(
        row_limit=p.row_limit, lookback_days=demo_api_pipeline.lookback_days, window=p.window
    ),
    pipeline_name="demo_api",
    db_name="demo_api.duckdb",
    refresh=None,  # incremental: preserve the updated_at cursor + existing rows across runs
    lookback_days=1,  # re-scan the last day each run for late updates
    grain="hour",  # timestamp cursor; backfillable via --start (mapped to updated_since)
    isolate_resources=True,  # users/orders/products are independent — one failing shouldn't block the rest
)


# ── demo_api_flaky: transient-error stress (request-level retry + backoff) ──


def _post_flaky(resource: str, rows: int) -> list[dict]:
    """POST /flaky, retrying its intentional 5xx failures with exponential backoff."""
    for attempt in Retrying(
        stop=stop_after_attempt(MAX_FLAKY_RETRIES),
        wait=wait_exponential(multiplier=1, min=1, max=30),
        retry=retry_if_exception(_is_retryable_status),
        reraise=True,
    ):
        with attempt:
            resp = requests.post(
                _url("/flaky"), json={"resource": resource, "rows": rows}, headers=_auth_headers(), timeout=60
            )
            resp.raise_for_status()
            return resp.json()
    return []  # unreachable (reraise=True), keeps type checkers happy


@dlt.resource(name=f"flaky_{FLAKY_RESOURCE}", write_disposition="append")
def flaky_resource(row_limit: int | None = None) -> Iterator[dict]:
    # append (not replace): each run accumulates, so N runs against the 50%-failing endpoint should
    # land exactly FLAKY_REQUEST_ROWS * N rows — the eventual-consistency-under-flakiness invariant.
    count = 0
    for row in _post_flaky(FLAKY_RESOURCE, FLAKY_REQUEST_ROWS):
        yield row
        count += 1
        if row_limit and count >= row_limit:
            return


@dlt.source
def demo_api_flaky_source(row_limit: int | None = None):
    yield flaky_resource(row_limit=row_limit)


def _validate_count(pipeline: dlt.Pipeline, table: str, expected: int) -> None:
    """Assert the table holds exactly `expected` rows (the per-run request contract, for replace loads)."""
    with pipeline.sql_client() as client:
        qualified = client.make_qualified_table_name(table)
        actual = client.execute_sql(f"SELECT count(*) FROM {qualified}")[0][0]
    if actual != expected:
        raise ValueError(f"{table}: expected {expected} rows, loaded {actual}")
    logger.info("count check passed", table=table, expected=expected, actual=actual)


def _validate_latest_load(pipeline: dlt.Pipeline, table: str, expected: int) -> None:
    """Assert the most recent load added exactly `expected` rows (per-run contract, for append loads).

    dlt stamps every row with `_dlt_load_id`; checking only the latest one validates this run's
    contribution regardless of how much has accumulated. Holds every run => N runs total expected*N.
    """
    with pipeline.sql_client() as client:
        q = client.make_qualified_table_name(table)
        actual = client.execute_sql(
            f"SELECT count(*) FROM {q} WHERE _dlt_load_id = (SELECT max(_dlt_load_id) FROM {q})"
        )[0][0]
    if actual != expected:
        raise ValueError(f"{table}: latest load expected {expected} rows, got {actual}")
    logger.info("count check passed", table=table, expected=expected, actual=actual, scope="latest-load")


def _validate_flaky(pipeline: dlt.Pipeline) -> None:
    _validate_latest_load(pipeline, f"flaky_{FLAKY_RESOURCE}", FLAKY_REQUEST_ROWS)


demo_api_flaky_pipeline = PipelineSpec(
    name="demo_api_flaky",
    description="Stress test: demo-data-api /flaky (501 ~50%) with retry+backoff; appends 100 rows/run",
    source=lambda p: demo_api_flaky_source(row_limit=p.row_limit),
    pipeline_name="demo_api_flaky",
    db_name="demo_api_flaky.duckdb",
    refresh=None,  # append: accumulate across runs (100*N rows after N runs); don't drop the table
    validate_fn=_validate_flaky,
)


# ── demo_api_limited: rate-limit stress (paginate + honor 429 Retry-After) ──


def _fetch_limited(resource: str, rows: int) -> list[dict]:
    """Paginate /limited (10 rows/page), sleeping on 429 per Retry-After before retrying the page."""
    total_pages = math.ceil(rows / LIMITED_ROWS_PER_PAGE)
    collected: list[dict] = []
    page = 1
    while page <= total_pages:
        resp = requests.post(
            _url("/limited"),
            json={"resource": resource, "rows": rows, "page": page},
            headers=_auth_headers(),
            timeout=60,
        )
        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", DEFAULT_RETRY_AFTER))
            logger.info("limited: rate-limited, waiting", retry_after=retry_after, page=page)
            time.sleep(retry_after)
            continue  # retry the same page
        resp.raise_for_status()
        body = resp.json()
        collected.extend(body["data"])
        if not body["has_next_page"]:
            break
        page += 1
    return collected


@dlt.resource(name=f"limited_{LIMITED_RESOURCE}", write_disposition="replace")
def limited_resource(row_limit: int | None = None) -> Iterator[dict]:
    count = 0
    for row in _fetch_limited(LIMITED_RESOURCE, LIMITED_REQUEST_ROWS):
        yield row
        count += 1
        if row_limit and count >= row_limit:
            return


@dlt.source
def demo_api_limited_source(row_limit: int | None = None):
    yield limited_resource(row_limit=row_limit)


def _validate_limited(pipeline: dlt.Pipeline) -> None:
    _validate_count(pipeline, f"limited_{LIMITED_RESOURCE}", LIMITED_REQUEST_ROWS)


demo_api_limited_pipeline = PipelineSpec(
    name="demo_api_limited",
    description="Stress test: demo-data-api /limited (10/page, 429 + Retry-After) with paginated backoff",
    source=lambda p: demo_api_limited_source(row_limit=p.row_limit),
    pipeline_name="demo_api_limited",
    db_name="demo_api_limited.duckdb",
    refresh="drop_resources",  # fresh sample each run
    validate_fn=_validate_limited,
)
