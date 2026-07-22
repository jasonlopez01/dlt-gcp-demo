"""Enqueue Cloud Tasks for API-triggered backfill fan-out.

`POST /api/pipelines/{name}/backfills` splits a window into chunks and enqueues one HTTP task per
chunk, each an authenticated `POST` to `/runs`. Cloud Tasks holds the connection to the (long)
chunk request and retries transient failures, so the original caller isn't holding it — the fix for
long-running backfills via the service. The queue's `max_concurrent_dispatches` controls how many
chunks run at once; set it to 1 so same-pipeline chunks stay sequential and lock-safe.

One thin, mockable seam (`enqueue_http_task`), like `utils/run_lock.py`.
"""

from google.cloud import tasks_v2

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.config.gcp_env import GCP_ENV_DATA
from dlt_gcp_demo.config.logging_config import get_logger
from dlt_gcp_demo.utils.gcp_auth.service_account import get_credentials

logger = get_logger(__name__)


def _credentials():
    """Impersonate the configured SA locally; None (ADC / Workload Identity) when deployed."""
    if GCP_ENV_DATA.IS_DEPLOYED or not APP_CONFIG.BIGQUERY_SERVICE_ACCOUNT:
        return None
    return get_credentials(target_service_account=APP_CONFIG.BIGQUERY_SERVICE_ACCOUNT)


def _client() -> tasks_v2.CloudTasksClient:
    creds = _credentials()
    return tasks_v2.CloudTasksClient(credentials=creds) if creds else tasks_v2.CloudTasksClient()


def enqueue_http_task(url: str, oidc_audience: str, method: str = "POST") -> str:
    """Enqueue an HTTP task calling `url`, authed with an OIDC token for the IAM-gated service.

    Returns the created task name. Requires `CLOUD_TASKS_QUEUE` + `CLOUD_TASKS_LOCATION`; the OIDC
    SA (`CLOUD_TASKS_SERVICE_ACCOUNT`, else `BIGQUERY_SERVICE_ACCOUNT`) needs `run.invoker` on the target,
    and the enqueuing identity needs `iam.serviceAccountTokenCreator` on that SA.
    """
    project = APP_CONFIG.BIGQUERY_PROJECT or GCP_ENV_DATA.GCP_PROJECT
    oidc_sa = APP_CONFIG.CLOUD_TASKS_SERVICE_ACCOUNT or APP_CONFIG.BIGQUERY_SERVICE_ACCOUNT
    client = _client()
    parent = client.queue_path(project, APP_CONFIG.CLOUD_TASKS_LOCATION, APP_CONFIG.CLOUD_TASKS_QUEUE)
    task = {
        "http_request": {
            "http_method": tasks_v2.HttpMethod[method],
            "url": url,
            "oidc_token": {"service_account_email": oidc_sa, "audience": oidc_audience},
        }
    }
    created = client.create_task(parent=parent, task=task)
    logger.info("enqueued backfill task", url=url, task=created.name)
    return created.name
