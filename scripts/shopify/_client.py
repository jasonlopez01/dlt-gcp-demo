"""Shared Shopify Admin GraphQL client for the data-generation scripts.

Reuses the app's auth (client-credentials token from Secret Manager) and store domain, so these
scripts run against the same store the pipeline reads. Run with APP_CONFIG_FILE set, e.g.:

    APP_CONFIG_FILE=local.env uv run python scripts/shopify/create_customers.py --count 5
"""

import requests

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.utils.shopify_auth import get_admin_token

API_VERSION = "2025-01"


def graphql(query: str, variables: dict | None = None) -> dict:
    """POST a GraphQL query/mutation; raise on transport or top-level GraphQL errors."""
    domain = APP_CONFIG.SHOPIFY_STORE_DOMAIN
    if not domain:
        raise SystemExit("SHOPIFY_STORE_DOMAIN is not set — check your APP_CONFIG_FILE.")
    resp = requests.post(
        f"https://{domain}/admin/api/{API_VERSION}/graphql.json",
        json={"query": query, "variables": variables or {}},
        headers={"X-Shopify-Access-Token": get_admin_token(domain), "Content-Type": "application/json"},
        timeout=30,
    )
    resp.raise_for_status()
    body = resp.json()
    if body.get("errors"):
        raise RuntimeError(f"GraphQL errors: {body['errors']}")
    return body["data"]


def run_mutation(query: str, variables: dict, mutation_field: str) -> dict:
    """Run a mutation and raise if it returned userErrors; return the mutation payload."""
    payload = graphql(query, variables)[mutation_field]
    errors = payload.get("userErrors") or []
    if errors:
        raise RuntimeError(f"{mutation_field} userErrors: {errors}")
    return payload
