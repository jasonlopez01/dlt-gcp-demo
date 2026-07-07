"""Shopify Admin GraphQL pipeline: orders, products & customers (incremental by updatedAt).

Shopify's REST Admin API is legacy (new apps must use the GraphQL Admin API as of 2025), so this
uses GraphQL. Each resource is fetched with cursor pagination, filtered by `updated_at` for
incremental loads, and merged on `id`. Orders/products/customers all get edited after creation
(refunds, fulfillment, price/inventory changes), so `PipelineSpec.lookback_days` re-scans a recent
window each run.

Auth: a client-credentials Admin API token from GCP Secret Manager (see utils.shopify_auth); the
store domain is config. Order line items normalize into a child table, so the flat schema loads
as parquet.
"""

import time
from collections.abc import Callable, Iterator
from datetime import UTC, datetime

import dlt
import requests
from dlt.common.exceptions import TerminalValueError

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.dlt.base import LoadWindow, PipelineSpec, parse_datetime, resolve_load_window
from dlt_gcp_demo.utils.shopify_auth import get_admin_token

API_VERSION = "2025-01"  # confirm against the store's supported versions at test time
PAGE_SIZE = 100
INITIAL_SINCE = "2020-01-01T00:00:00Z"  # cursor start on the first run (full backfill)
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


def _graphql(query: str, variables: dict) -> dict:
    """POST a GraphQL query, retrying on Shopify's cost-based THROTTLED errors (leaky bucket)."""
    for attempt in range(MAX_THROTTLE_RETRIES):
        resp = requests.post(
            _endpoint(),
            json={"query": query, "variables": variables},
            headers={"X-Shopify-Access-Token": _token(), "Content-Type": "application/json"},
            timeout=60,
        )
        resp.raise_for_status()
        body = resp.json()
        errors = body.get("errors")
        if not errors:
            return body
        if any((e.get("extensions") or {}).get("code") == "THROTTLED" for e in errors):
            time.sleep(2**attempt)  # back off and let the bucket refill
            continue
        raise RuntimeError(f"Shopify GraphQL errors: {errors}")
    raise RuntimeError("Shopify GraphQL: exceeded throttle retries")


def _to_shopify(dt: datetime) -> str:
    """Format a datetime for Shopify's `updated_at` search filter."""
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _load_connection(
    query: str,
    root_field: str,
    clean: Callable[[dict], dict],
    row_limit: int | None,
    lookback_days: int,
    window: LoadWindow | None,
) -> Iterator[dict]:
    """Incrementally load a GraphQL connection. `resolve_load_window` picks the [start, end] range:
    an explicit backfill `window`, else resume from the `updated_at` cursor minus a `lookback_days`
    window, else the full backfill. Page through with `after`/`endCursor` and yield cleaned rows;
    `merge` on `id` keeps re-fetched rows idempotent while applying edits.
    """
    state = dlt.current.resource_state()
    last_updated = state.get("last_updated_at")
    start_dt, end_dt = resolve_load_window(
        cursor=parse_datetime(last_updated) if last_updated else None,
        lookback_days=lookback_days,
        default_start=parse_datetime(INITIAL_SINCE),
        default_end=datetime.now(UTC),
        window=window,
    )
    # hour-grain: bound both ends of Shopify's `updated_at` filter. The upper bound is benign for a
    # scheduled run (end = now) and lets an explicit backfill target a closed window.
    filter_str = f"updated_at:>='{_to_shopify(start_dt)}' AND updated_at:<='{_to_shopify(end_dt)}'"

    cursor = None
    count = 0
    max_updated = last_updated or INITIAL_SINCE
    while True:
        body = _graphql(query, {"first": PAGE_SIZE, "after": cursor, "query": filter_str})
        connection = body["data"][root_field]
        for edge in connection["edges"]:
            row = clean(edge["node"])
            yield row
            if row.get("updated_at") and row["updated_at"] > max_updated:
                max_updated = row["updated_at"]
            count += 1
            if row_limit and count >= row_limit:
                state["last_updated_at"] = max_updated
                return
        page_info = connection["pageInfo"]
        if not page_info["hasNextPage"]:
            break
        cursor = page_info["endCursor"]
    state["last_updated_at"] = max_updated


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


@dlt.resource(name="shopify_orders", write_disposition="merge", primary_key="id")
def shopify_orders(
    row_limit: int | None = None, lookback_days: int = 0, window: LoadWindow | None = None
) -> Iterator[dict]:
    yield from _load_connection(ORDERS_QUERY, "orders", _clean_order, row_limit, lookback_days, window)


@dlt.resource(name="shopify_products", write_disposition="merge", primary_key="id")
def shopify_products(
    row_limit: int | None = None, lookback_days: int = 0, window: LoadWindow | None = None
) -> Iterator[dict]:
    yield from _load_connection(PRODUCTS_QUERY, "products", _clean_product, row_limit, lookback_days, window)


@dlt.resource(name="shopify_customers", write_disposition="merge", primary_key="id")
def shopify_customers(
    row_limit: int | None = None, lookback_days: int = 0, window: LoadWindow | None = None
) -> Iterator[dict]:
    yield from _load_connection(CUSTOMERS_QUERY, "customers", _clean_customer, row_limit, lookback_days, window)


@dlt.source
def shopify_source(row_limit: int | None = None, lookback_days: int = 0, window: LoadWindow | None = None):
    yield shopify_orders(row_limit=row_limit, lookback_days=lookback_days, window=window)
    yield shopify_products(row_limit=row_limit, lookback_days=lookback_days, window=window)
    yield shopify_customers(row_limit=row_limit, lookback_days=lookback_days, window=window)


shopify_pipeline = PipelineSpec(
    name="shopify",
    description="Shopify store orders, products & customers via the GraphQL Admin API",
    source=lambda p: shopify_source(
        row_limit=p.row_limit, lookback_days=shopify_pipeline.lookback_days, window=p.window
    ),
    pipeline_name="shopify",
    db_name="shopify.duckdb",
    refresh=None,  # incremental: preserve the updatedAt cursor + existing rows across runs
    lookback_days=7,  # orders get edited/refunded/fulfilled after creation — re-scan the last week
    grain="hour",  # timestamp-level cursor; backfillable via --start/--end (sub-day precision)
    # parquet (default): dlt normalizes order line items into a child table, so there are no
    # json columns to force jsonl.
)
