"""Shopify Admin API auth via the OAuth client credentials grant.

Shopify removed the copy-paste static Admin API token workflow; server-to-server integrations
now exchange the app's client id + client secret for a short-lived (24h) access token via the
client credentials grant. The client id/secret live in GCP Secret Manager (ids in config); the
resulting token is cached in-process well under its expiry.

https://shopify.dev/docs/apps/build/authentication-authorization/access-tokens/client-credentials-grant
"""

import requests
from dlt.common.exceptions import TerminalValueError

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.utils.cache import timed_lru_cache
from dlt_gcp_demo.utils.gcp_secrets import get_secret

TOKEN_CACHE_LIFETIME_SECONDS = 12 * 3600  # well under Shopify's 24h token expiry


@timed_lru_cache(seconds=TOKEN_CACHE_LIFETIME_SECONDS)
def get_admin_token(store_domain: str) -> str:
    """Exchange the app's client id/secret (from Secret Manager) for a 24h Admin API access token."""
    if not (APP_CONFIG.SHOPIFY_CLIENT_ID_SECRET and APP_CONFIG.SHOPIFY_CLIENT_SECRET_SECRET):
        # terminal: config error, not retryable (see registry._is_retryable)
        raise TerminalValueError("SHOPIFY_CLIENT_ID_SECRET / SHOPIFY_CLIENT_SECRET_SECRET are not configured.")
    resp = requests.post(
        f"https://{store_domain}/admin/oauth/access_token",
        data={
            "grant_type": "client_credentials",
            "client_id": get_secret(APP_CONFIG.SHOPIFY_CLIENT_ID_SECRET),
            "client_secret": get_secret(APP_CONFIG.SHOPIFY_CLIENT_SECRET_SECRET),
        },
        timeout=30,
    )
    resp.raise_for_status()
    return resp.json()["access_token"]
