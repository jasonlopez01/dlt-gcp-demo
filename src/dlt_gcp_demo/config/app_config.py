"""Runtime app configuration — constants and settings loaded from a .env file in config/app_envs/.

Set the APP_CONFIG_FILE environment variable to the filename of the env file to load, e.g.:
    export APP_CONFIG_FILE=local.env  # resolved from config/app_configs/

For deployment configuration (Cloud Run, Cloud Batch, etc.), see config/deploy_configs/ and scripts/.
"""

import os
from enum import StrEnum
from typing import Annotated

from pydantic import Field, StringConstraints
from pydantic_settings import BaseSettings, SettingsConfigDict

CONFIG_ROOT_DIR = os.path.dirname(os.path.abspath(__file__))


class LogLevel(StrEnum):
    """Log level options"""

    CRITICAL = "CRITICAL"
    ERROR = "ERROR"
    WARNING = "WARNING"
    INFO = "INFO"
    DEBUG = "DEBUG"


class AppConfigModel(BaseSettings):
    """Runtime app configuration — values loaded from a .env file at startup."""

    model_config = SettingsConfigDict(str_strip_whitespace=True, extra="ignore", env_file_encoding="utf-8")

    # App
    APP_NAME: str = Field(description="Application name.")
    APP_ENV: Annotated[str, StringConstraints(to_lower=True)] = Field(
        description="Application environment (ex. `prod`, `dev`, `local`, etc.)."
    )
    HEALTH_CHECK_ROUTE: str = Field(description="API route to use as health check.", default="/healthcheck")
    LOG_LEVEL: LogLevel = Field(default=LogLevel.INFO)

    # Can add other project-specific runtime constants below
    LOCAL_PIPELINES_DIR: str = Field(
        description="Directory to store local pipelines.",
        default=os.path.normpath(os.path.join(CONFIG_ROOT_DIR, "..", "..", "..", "local_pipelines")),
    )

    # dlt pipeline destination
    PIPELINE_DESTINATION: Annotated[str, StringConstraints(to_lower=True)] = Field(
        default="duckdb", description="dlt destination: 'duckdb' (local) or 'bigquery' (cloud)."
    )
    PIPELINE_ROW_LIMIT: int | None = Field(
        default=None,
        description="If set, cap each pipeline resource to N records (count validation is skipped). None = full load. Handy for dev loops and cheap smoke tests; leave unset in prod.",
    )
    PIPELINE_BUFFER_MAX_ITEMS: int | None = Field(
        default=None,
        description="Cap dlt's data-writer buffer (rows held in memory before flushing to file); "
        "bounds peak memory on fat-row catalogs. None = dlt default (5000). A "
        "DATA_WRITER__BUFFER_MAX_ITEMS env var still overrides this (dlt resolves env first).",
    )
    PIPELINE_EXTRACT_WORKERS: int | None = Field(
        default=3,
        description="Thread-pool size for extracting a source's resources concurrently (when "
        "PipelineSpec.parallelize is on). Default 3: covers the 3-resource sources fully and caps "
        "pokemon's 6 catalogs at 3 concurrent (most of the speedup, less rate-limit pressure than "
        "dlt's default of 5) and easier on a 1-vCPU instance. Lower it to reduce concurrent requests "
        "to a rate-limited source or to cap peak memory (more concurrent resources = more buffers).",
    )
    # BigQuery settings — only used when PIPELINE_DESTINATION=bigquery
    BIGQUERY_PROJECT: str | None = Field(
        default=None, description="GCP project for BigQuery. Falls back to the deployed project (GCP_ENV_DATA)."
    )
    BIGQUERY_LOCATION: str = Field(default="US", description="BigQuery dataset location.")
    BIGQUERY_SERVICE_ACCOUNT: str | None = Field(
        default=None,
        description="Service account to impersonate for BigQuery from local/dev runs. Unused when deployed.",
    )
    BIGQUERY_STAGING_BUCKET: str | None = Field(
        default=None,
        description="gs:// URI for GCS load staging (bulk-load into BigQuery). None = no staging (streaming inserts).",
    )

    # Cloud Tasks — fan-out queue for API-triggered chunked backfills (POST /backfills enqueues one
    # task per chunk, each an authenticated POST to /runs). None = the backfills endpoint is disabled.
    CLOUD_TASKS_QUEUE: str | None = Field(
        default=None, description="Cloud Tasks queue id for backfill fan-out. None disables POST /backfills."
    )
    CLOUD_TASKS_LOCATION: str | None = Field(
        default=None, description="Cloud Tasks queue location/region (e.g. 'us-west1')."
    )
    CLOUD_TASKS_SERVICE_ACCOUNT: str | None = Field(
        default=None,
        description="Service account whose OIDC token Cloud Tasks attaches when calling the IAM-gated "
        "service (needs run.invoker on it). Defaults to BIGQUERY_SERVICE_ACCOUNT when unset.",
    )
    SERVICE_BASE_URL: str | None = Field(
        default=None,
        description="Public base URL of this service, used to build backfill task targets. Unset = "
        "derive from the incoming request (works behind Cloud Run's proxy).",
    )

    # Shopify
    SHOPIFY_STORE_DOMAIN: str | None = Field(
        default=None, description="Shopify store domain, e.g. 'my-dev-store.myshopify.com'."
    )

    # demo-data-api (IAM-protected Cloud Run service; ingested via a service-account ID token).
    # Doubles as the token audience. Local runs impersonate BIGQUERY_SERVICE_ACCOUNT; deployed uses ADC.
    DEMO_API_BASE_URL: str | None = Field(
        default=None, description="Base URL of the deployed demo-data-api Cloud Run service (also the token audience)."
    )

    # Secret references — the Secret Manager secret *id* (not the value), resolved at runtime.
    MARKETSTACK_API_KEY_SECRET: str | None = Field(
        default=None, description="GCP Secret Manager secret id holding the Marketstack API access key."
    )
    # Shopify uses the OAuth client credentials grant (no static token); these hold the app's
    # client id / secret, exchanged at runtime for a 24h Admin API access token.
    SHOPIFY_CLIENT_ID_SECRET: str | None = Field(
        default=None, description="GCP Secret Manager secret id holding the Shopify app client id."
    )
    SHOPIFY_CLIENT_SECRET_SECRET: str | None = Field(
        default=None, description="GCP Secret Manager secret id holding the Shopify app client secret."
    )
    # Spotify Web API — Client Credentials (app-only) flow: the client id/secret are exchanged at
    # runtime for a ~1h bearer token (see utils.spotify_auth). Personalized endpoints (a user's top
    # items, library, playlists) need the user-auth flow and are intentionally out of scope.
    SPOTIFY_CLIENT_ID_SECRET: str | None = Field(
        default=None, description="GCP Secret Manager secret id holding the Spotify app client id."
    )
    SPOTIFY_CLIENT_SECRET_SECRET: str | None = Field(
        default=None, description="GCP Secret Manager secret id holding the Spotify app client secret."
    )


# Load app config from a .env file in config/app_envs/, specified by filename via APP_CONFIG_FILE.
if "APP_CONFIG_FILE" not in os.environ:
    raise FileNotFoundError(
        "Missing environment variable APP_CONFIG_FILE. Set it to a filename in config/app_configs/, e.g. export APP_CONFIG_FILE=local.env"
    )

_config_filename = os.path.basename(os.environ["APP_CONFIG_FILE"])
if _config_filename != os.environ["APP_CONFIG_FILE"].strip():
    raise ValueError(
        f"APP_CONFIG_FILE must be a plain filename with no path components, got: {os.environ['APP_CONFIG_FILE']!r}"
    )

APP_CONFIG_FILE = os.path.join(CONFIG_ROOT_DIR, "app_configs", _config_filename)

if not os.path.isfile(APP_CONFIG_FILE):
    raise FileNotFoundError(f"App config file was not found at {APP_CONFIG_FILE}")


# Create app config model instance so it can be imported and referenced from the app logic
APP_CONFIG = AppConfigModel(_env_file=APP_CONFIG_FILE)
