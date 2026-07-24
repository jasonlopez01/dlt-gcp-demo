#!/usr/bin/env bash

# Create (or update) the GCS staging bucket dlt uses to bulk-load into BigQuery.
#
# When PIPELINE_DESTINATION=bigquery and BIGQUERY_STAGING_BUCKET is set, dlt writes load files to
# this bucket and BigQuery bulk-loads from them (faster/cheaper than streaming inserts). It's also
# where the per-pipeline run-lock objects live (utils/run_lock.py, under _locks/). Each environment
# gets its own bucket so stage and prod never share staging state.
#
# Bucket name + location come from the app config (BIGQUERY_STAGING_BUCKET, BIGQUERY_LOCATION),
# project from the deploy config — single source of truth with what the running service reads.
# Idempotent: creates the bucket if absent, (re)applies uniform access + a lifecycle rule that
# expires transient staging objects (dlt deletes them after a successful load; this reaps orphans),
# and grants the runtime service account object read/write (roles/storage.objectUser — write files,
# read them for load, delete after; least privilege under uniform bucket-level access).
#
# Usage:
#   ./scripts/create_staging_bucket.sh <deploy_config_file>
#
# After it runs, set BIGQUERY_STAGING_BUCKET in the app config and redeploy.

set -euo pipefail

DEPLOY_CONFIG_FILENAME=${1:?"deploy config required, e.g. stage.deploy.env"}
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "${SCRIPT_DIR}")"

source "${PROJECT_ROOT}/deploy_configs/${DEPLOY_CONFIG_FILENAME}"           # GCP_PROJECT, SERVICE_ACCOUNT_EMAIL, APP_CONFIG
source "${PROJECT_ROOT}/src/dlt_gcp_demo/config/app_configs/${APP_CONFIG}"  # BIGQUERY_STAGING_BUCKET, BIGQUERY_LOCATION

BUCKET_URL="${BIGQUERY_STAGING_BUCKET:?"BIGQUERY_STAGING_BUCKET not set in ${APP_CONFIG}"}"
LOCATION="${BIGQUERY_LOCATION:-US}"
STAGING_EXPIRE_DAYS="${STAGING_EXPIRE_DAYS:-7}"

if gcloud storage buckets describe "${BUCKET_URL}" --project="${GCP_PROJECT}" >/dev/null 2>&1; then
    echo "Bucket ${BUCKET_URL} already exists; reapplying settings..."
else
    echo "Creating bucket ${BUCKET_URL} in ${LOCATION} (${GCP_PROJECT})..."
    gcloud storage buckets create "${BUCKET_URL}" \
        --project="${GCP_PROJECT}" \
        --location="${LOCATION}" \
        --uniform-bucket-level-access \
        --public-access-prevention
fi

# Lifecycle: staging + lock objects are transient, so expire anything left behind by a crashed run.
LIFECYCLE_FILE="$(mktemp)"
trap 'rm -f "${LIFECYCLE_FILE}"' EXIT
cat >"${LIFECYCLE_FILE}" <<JSON
{"rule": [{"action": {"type": "Delete"}, "condition": {"age": ${STAGING_EXPIRE_DAYS}}}]}
JSON
gcloud storage buckets update "${BUCKET_URL}" --project="${GCP_PROJECT}" --lifecycle-file="${LIFECYCLE_FILE}"

# Grant the runtime SA object read/write (idempotent). Uniform bucket-level access means IAM only,
# no per-object ACLs, so this bucket-level binding is what lets the service stage loads here.
if [[ -n "${SERVICE_ACCOUNT_EMAIL:-}" ]]; then
    echo "Granting ${SERVICE_ACCOUNT_EMAIL} roles/storage.objectUser on ${BUCKET_URL}..."
    gcloud storage buckets add-iam-policy-binding "${BUCKET_URL}" \
        --project="${GCP_PROJECT}" \
        --member="serviceAccount:${SERVICE_ACCOUNT_EMAIL}" \
        --role="roles/storage.objectUser" >/dev/null
fi

echo "Done. Staging bucket ${BUCKET_URL} ready (objects expire after ${STAGING_EXPIRE_DAYS}d)."
echo "Set BIGQUERY_STAGING_BUCKET=\"${BUCKET_URL}\" in ${APP_CONFIG} and redeploy."
