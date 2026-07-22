#!/usr/bin/env bash

# Create (or update) the Cloud Tasks queue used for API-triggered backfill fan-out.
#
# The queue dispatches one HTTP task per backfill chunk to the service's /runs endpoint.
# max-concurrent-dispatches=1 keeps same-pipeline chunks sequential (so they don't trip the
# per-pipeline run lock / corrupt shared dlt state). Queue name + location come from the app config
# (single source of truth with what the running service reads), project/region from the deploy config.
#
# Usage:
#   ./scripts/create_cloud_tasks_queue.sh <deploy_config_file>
#
# After creating the queue, grant the OIDC SA (CLOUD_TASKS_SERVICE_ACCOUNT, else BIGQUERY_SERVICE_ACCOUNT)
# roles/run.invoker on the service, set CLOUD_TASKS_QUEUE in the app config, and redeploy.

set -euo pipefail

DEPLOY_CONFIG_FILENAME=${1:?"deploy config required, e.g. stage.deploy.env"}
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "${SCRIPT_DIR}")"

source "${PROJECT_ROOT}/deploy_configs/${DEPLOY_CONFIG_FILENAME}"           # GCP_PROJECT, GCP_REGION, APP_CONFIG
source "${PROJECT_ROOT}/src/dlt_gcp_demo/config/app_configs/${APP_CONFIG}"  # CLOUD_TASKS_QUEUE, CLOUD_TASKS_LOCATION

QUEUE="${CLOUD_TASKS_QUEUE:?"CLOUD_TASKS_QUEUE not set in ${APP_CONFIG}"}"
LOCATION="${CLOUD_TASKS_LOCATION:-${GCP_REGION}}"

if gcloud tasks queues describe "${QUEUE}" --location="${LOCATION}" --project="${GCP_PROJECT}" >/dev/null 2>&1; then
    ACTION=update
else
    ACTION=create
fi

echo "${ACTION} Cloud Tasks queue '${QUEUE}' in ${LOCATION} (${GCP_PROJECT})..."
gcloud tasks queues "${ACTION}" "${QUEUE}" \
    --location="${LOCATION}" \
    --project="${GCP_PROJECT}" \
    --max-concurrent-dispatches=1 \
    --max-dispatches-per-second=1 \
    --max-attempts=5 \
    --min-backoff=10s \
    --max-backoff=300s

echo "Done. Queue '${QUEUE}' ready."
