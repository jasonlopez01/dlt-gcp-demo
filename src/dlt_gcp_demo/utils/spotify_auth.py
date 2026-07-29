"""Spotify Web API auth via the OAuth client credentials grant.

The Client Credentials flow authenticates the app itself (no user), which is all the non-personalized
endpoints we use (search, artists, tracks, albums, browse) need. We exchange the app's client id +
client secret for a short-lived (~1h) bearer token via HTTP Basic auth against the token endpoint.
The client id/secret live in GCP Secret Manager (ids in config); the resulting token is cached
in-process well under its expiry.

Personalized data (a user's top items, saved library, playlists) requires the Authorization Code
flow (user login) and is intentionally out of scope.

https://developer.spotify.com/documentation/web-api/tutorials/client-credentials-flow
"""

import base64

import requests
from dlt.common.exceptions import TerminalValueError

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.utils.cache import timed_lru_cache
from dlt_gcp_demo.utils.gcp_secrets import get_secret

TOKEN_URL = "https://accounts.spotify.com/api/token"
TOKEN_CACHE_LIFETIME_SECONDS = 50 * 60  # Spotify tokens expire in ~3600s; refresh well under that


@timed_lru_cache(seconds=TOKEN_CACHE_LIFETIME_SECONDS)
def get_access_token() -> str:
    """Exchange the app's client id/secret (from Secret Manager) for a ~1h bearer token."""
    if not (APP_CONFIG.SPOTIFY_CLIENT_ID_SECRET and APP_CONFIG.SPOTIFY_CLIENT_SECRET_SECRET):
        # terminal: config error, not retryable (see registry._is_retryable)
        raise TerminalValueError("SPOTIFY_CLIENT_ID_SECRET / SPOTIFY_CLIENT_SECRET_SECRET are not configured.")
    client_id = get_secret(APP_CONFIG.SPOTIFY_CLIENT_ID_SECRET)
    client_secret = get_secret(APP_CONFIG.SPOTIFY_CLIENT_SECRET_SECRET)
    basic = base64.b64encode(f"{client_id}:{client_secret}".encode()).decode()
    resp = requests.post(
        TOKEN_URL,
        data={"grant_type": "client_credentials"},
        headers={"Authorization": f"Basic {basic}", "Content-Type": "application/x-www-form-urlencoded"},
        timeout=30,
    )
    resp.raise_for_status()
    return resp.json()["access_token"]
