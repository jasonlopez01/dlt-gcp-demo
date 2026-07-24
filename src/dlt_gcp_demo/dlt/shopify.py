"""Shopify Admin GraphQL pipeline: orders, products & customers (incremental by updatedAt).

Shopify's REST Admin API is legacy (new apps must use the GraphQL Admin API as of 2025), so this
uses GraphQL. Each resource is fetched with cursor pagination, filtered by `updated_at` for
incremental loads via the shared `incremental_rows` loop, and merged on `id`. Orders/products/
customers all get edited after creation (refunds, fulfillment, price/inventory changes), so a
lookback window re-scans recent days each run.

Auth: a client-credentials Admin API token from GCP Secret Manager (see utils.shopify_auth); the
store domain is config. Order line items normalize into a child table, so the flat schema loads
as parquet.
"""

from collections.abc import Callable, Iterator
from datetime import UTC, datetime

import dlt
import requests
from dlt.common.exceptions import TerminalValueError

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.dlt.base import LoadWindow, PipelineSpec, incremental_rows, parse_datetime
from dlt_gcp_demo.dlt.http_client import request_json
from dlt_gcp_demo.utils.shopify_auth import get_admin_token

API_VERSION = "2025-01"  # confirm against the store's supported versions at test time
PAGE_SIZE = 100
INITIAL_SINCE = "2020-01-01T00:00:00Z"  # cursor start on the first run (full backfill)
LOOKBACK_DAYS = 7  # orders get edited/refunded/fulfilled after creation — re-scan the last week
MAX_THROTTLE_RETRIES = 5


def _store_domain() -> str:
    domain = APP_CONFIG.SHOPIFY_STORE_DOMAIN
    if not domain:
        # terminal: config error, not retryable (see registry._is_retryable)
        raise TerminalValueError("SHOPIFY_STORE_DOMAIN is not set — configure the store domain.")
    return domain


def _endpoint() -> str:
    return f"https://{_store_domain()}/admin/api/{API_VERSION}/graphql.json"


def _token() -> str:
    return get_admin_token(_store_domain())


def _retry_throttled(response: requests.Response | None, exception: BaseException | None) -> bool:
    """Shared-client retry predicate for Shopify's cost-based rate limit (leaky bucket).

    Shopify signals throttling as a THROTTLED GraphQL error inside a 200 response, so a status
    policy can't see it; this predicate retries those (with the client's backoff, letting the
    bucket refill) while leaving every other body for `_graphql` to inspect.
    """
    if response is None or response.status_code != 200:
        return False
    try:
        errors = response.json().get("errors") or []
    except ValueError:
        return False
    return any((e.get("extensions") or {}).get("code") == "THROTTLED" for e in errors)


def _graphql(query: str, variables: dict) -> dict:
    """POST a GraphQL query; the shared client retries transport failures and THROTTLED bodies.

    If the throttle retries run out, the client returns the last THROTTLED body and the errors
    check below raises it, so exhaustion still fails loudly.
    """
    body = request_json(
        "POST",
        _endpoint(),
        json={"query": query, "variables": variables},
        headers={"X-Shopify-Access-Token": _token(), "Content-Type": "application/json"},
        max_attempts=MAX_THROTTLE_RETRIES,
        retry_condition=_retry_throttled,
    )
    errors = body.get("errors")
    if errors:
        raise RuntimeError(f"Shopify GraphQL errors: {errors}")
    return body


def _to_shopify(dt: datetime) -> str:
    """Format a datetime for Shopify's `updated_at` search filter."""
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _load_connection(
    query: str,
    root_field: str,
    clean: Callable[[dict], dict],
    window: LoadWindow | None,
) -> Iterator[dict]:
    """Incrementally load a GraphQL connection through the shared `incremental_rows` loop.

    Pages with `after`/`endCursor` under an `updated_at` range filter; `merge` on `id` keeps
    re-fetched rows idempotent while applying edits.
    """

    def fetch(start_dt: datetime, end_dt: datetime) -> Iterator[dict]:
        # bound both ends of Shopify's filter: the end instant is inclusive (end-of-day for an
        # explicit window, now for a scheduled run), so a backfill targets a closed range.
        filter_str = f"updated_at:>='{_to_shopify(start_dt)}' AND updated_at:<='{_to_shopify(end_dt)}'"
        cursor = None
        while True:
            body = _graphql(query, {"first": PAGE_SIZE, "after": cursor, "query": filter_str})
            connection = body["data"][root_field]
            for edge in connection["edges"]:
                yield clean(edge["node"])
            page_info = connection["pageInfo"]
            if not page_info["hasNextPage"]:
                return
            cursor = page_info["endCursor"]

    yield from incremental_rows(
        fetch,
        cursor_from_row=lambda r: r.get("updated_at"),
        default_start=parse_datetime(INITIAL_SINCE),
        lookback_days=LOOKBACK_DAYS,
        window=window,
        state_key="last_updated_at",
    )


# ── GraphQL queries (sorted by UPDATED_AT so the cursor advances monotonically) ──

ORDERS_QUERY = """
query($first: Int!, $after: String, $query: String) {
  orders(first: $first, after: $after, query: $query, sortKey: UPDATED_AT) {
    edges {
      node {
        id name createdAt updatedAt
        displayFinancialStatus displayFulfillmentStatus
        currentTotalPriceSet { shopMoney { amount currencyCode } }
        customer { id }
        lineItems(first: 50) { edges { node { title quantity sku } } }
      }
    }
    pageInfo { hasNextPage endCursor }
  }
}
"""

PRODUCTS_QUERY = """
query($first: Int!, $after: String, $query: String) {
  products(first: $first, after: $after, query: $query, sortKey: UPDATED_AT) {
    edges {
      node { id title handle status vendor productType totalInventory createdAt updatedAt }
    }
    pageInfo { hasNextPage endCursor }
  }
}
"""

CUSTOMERS_QUERY = """
query($first: Int!, $after: String, $query: String) {
  customers(first: $first, after: $after, query: $query, sortKey: UPDATED_AT) {
    edges {
      node {
        id firstName lastName email createdAt updatedAt numberOfOrders
        amountSpent { amount currencyCode }
      }
    }
    pageInfo { hasNextPage endCursor }
  }
}
"""


def _money(node: dict, key: str) -> dict:
    money = (node.get(key) or {}).get("shopMoney") if key == "currentTotalPriceSet" else node.get(key)
    money = money or {}
    return {"amount": money.get("amount"), "currency": money.get("currencyCode")}


def _clean_order(n: dict) -> dict:
    total = _money(n, "currentTotalPriceSet")
    return {
        "id": n["id"],
        "name": n.get("name"),
        "created_at": n.get("createdAt"),
        "updated_at": n.get("updatedAt"),
        "financial_status": n.get("displayFinancialStatus"),
        "fulfillment_status": n.get("displayFulfillmentStatus"),
        "total_amount": total["amount"],
        "currency": total["currency"],
        "customer_id": (n.get("customer") or {}).get("id"),
        "line_items": [e["node"] for e in (n.get("lineItems") or {}).get("edges", [])],  # nested json
    }


def _clean_product(n: dict) -> dict:
    return {
        "id": n["id"],
        "title": n.get("title"),
        "handle": n.get("handle"),
        "status": n.get("status"),
        "vendor": n.get("vendor"),
        "product_type": n.get("productType"),
        "total_inventory": n.get("totalInventory"),
        "created_at": n.get("createdAt"),
        "updated_at": n.get("updatedAt"),
    }


def _clean_customer(n: dict) -> dict:
    spent = _money(n, "amountSpent")
    return {
        "id": n["id"],
        "first_name": n.get("firstName"),
        "last_name": n.get("lastName"),
        "email": n.get("email"),
        "number_of_orders": n.get("numberOfOrders"),
        "amount_spent": spent["amount"],
        "currency": spent["currency"],
        "created_at": n.get("createdAt"),
        "updated_at": n.get("updatedAt"),
    }


@dlt.resource(name="shopify_orders", write_disposition="merge", primary_key="id", parallelized=True)
def shopify_orders(window: LoadWindow | None = None) -> Iterator[dict]:
    yield from _load_connection(ORDERS_QUERY, "orders", _clean_order, window)


@dlt.resource(name="shopify_products", write_disposition="merge", primary_key="id", parallelized=True)
def shopify_products(window: LoadWindow | None = None) -> Iterator[dict]:
    yield from _load_connection(PRODUCTS_QUERY, "products", _clean_product, window)


@dlt.resource(name="shopify_customers", write_disposition="merge", primary_key="id", parallelized=True)
def shopify_customers(window: LoadWindow | None = None) -> Iterator[dict]:
    yield from _load_connection(CUSTOMERS_QUERY, "customers", _clean_customer, window)


@dlt.source
def shopify_source(window: LoadWindow | None = None):
    yield shopify_orders(window=window)
    yield shopify_products(window=window)
    yield shopify_customers(window=window)


shopify_pipeline = PipelineSpec(
    name="shopify",
    description="Shopify store orders, products & customers via the GraphQL Admin API",
    source=lambda p: shopify_source(window=p.window),
    pipeline_name="shopify",
    db_name="shopify.duckdb",
    refresh=None,  # incremental: preserve the updatedAt cursor + existing rows across runs
    incremental=True,  # timestamp cursor; backfillable via --start/--end (whole days)
    # parquet (default): dlt normalizes order line items into a child table, so there are no
    # json columns to force jsonl.
)
