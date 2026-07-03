"""Fetch secrets from GCP Secret Manager at runtime.

The app stores secret *references* (a Secret Manager secret id) in config, not the secret values
themselves, and resolves them here at run time — instead of dlt's usual toml/env-var secrets.

Access uses the same identity as the rest of the app: impersonate the configured service account
locally (so a dev's own ADC needs no direct access to the secret), and rely on ADC / Workload
Identity when deployed. The service account needs `roles/secretmanager.secretAccessor`.
"""

from google.cloud import secretmanager

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.config.gcp_env import GCP_ENV_DATA
from dlt_gcp_demo.utils.cache import timed_lru_cache
from dlt_gcp_demo.utils.gcp_auth.service_account import get_credentials

SECRET_CACHE_LIFETIME_SECONDS = 600


def _credentials():
    """Impersonate the configured SA locally; return None (ADC / Workload Identity) when deployed."""
    if GCP_ENV_DATA.IS_DEPLOYED or not APP_CONFIG.BIGQUERY_SERVICE_ACCOUNT:
        return None
    return get_credentials(target_service_account=APP_CONFIG.BIGQUERY_SERVICE_ACCOUNT)


@timed_lru_cache(seconds=SECRET_CACHE_LIFETIME_SECONDS)
def get_secret(secret_id: str, project: str | None = None, version: str = "latest") -> str:
    """Return the string payload of a Secret Manager secret version.

    project defaults to the configured BigQuery project (or the deployed project). Cached briefly
    so repeated lookups within a run don't re-hit the API.
    """
    project = project or APP_CONFIG.BIGQUERY_PROJECT or GCP_ENV_DATA.GCP_PROJECT
    creds = _credentials()
    client = (
        secretmanager.SecretManagerServiceClient(credentials=creds)
        if creds
        else secretmanager.SecretManagerServiceClient()
    )
    name = f"projects/{project}/secrets/{secret_id}/versions/{version}"
    response = client.access_secret_version(name=name)
    return response.payload.data.decode("utf-8")
