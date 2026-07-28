#!/usr/bin/env bash

# Submit a one-off Google Cloud Batch job that runs the CLI (dlt-gcp-demo <args>) on a Compute
# Engine VM — a third run-target alongside the Cloud Run Service (API) and Cloud Run Job (CLI).
#
# Reuses the image the Cloud Run Job already built (resolved from the deployed job), so there's no
# separate build. It invokes the CLI with an explicit console-script entrypoint (NOT the buildpack
# launcher's process types — Batch runs the image default, the web server, if you don't set an
# explicit entrypoint). PYTHONUNBUFFERED=1 so logs stream to Cloud Logging. Unlike Cloud Run Jobs
# there's no deploy/execute split: each submit IS a full one-off run.
#
# The Batch job spec lives in deploy_configs/cloud_batch_job.template.json (override per-env with
# GCB_JOB_TEMPLATE) as a ${VAR}-placeholder template; this script fills it from the deploy config +
# resolved image/args and validates it's well-formed JSON before submitting.
#
# Usage:
#   ./scripts/submit_cloud_batch_job.sh <deploy_config_file> <cli args...>
#   ./scripts/submit_cloud_batch_job.sh stage.deploy.env run pokemon --full
#
# Requirements:
#   - Cloud Run Job already deployed (make deploy_gcrj) so its image exists in Artifact Registry
#   - batch.googleapis.com + compute.googleapis.com enabled
#   - submitter: roles/batch.jobsEditor + iam.serviceAccountUser on SERVICE_ACCOUNT_EMAIL
#   - runtime SA: roles/artifactregistry.reader (image pull) + roles/batch.agentReporter
#     + roles/logging.logWriter (so the Batch agent ships container logs to Cloud Logging)
#     + its existing workload roles (BigQuery, GCS, Secret Manager, run.invoker)

set -euo pipefail

DEPLOY_CONFIG_FILENAME=${1:?"deploy config required, e.g. stage.deploy.env"}
shift
if [[ $# -eq 0 ]]; then
    echo "Error: CLI args required, e.g. 'run pokemon --full'"
    exit 1
fi
CLI_ARGS="$*"
# The buildpack image's default ENTRYPOINT is /cnb/process/web (the API server), and the venv isn't
# on PATH — so we set entrypoint to the console script's FULL path (verified by inspecting the image)
# and pass the CLI args as commands. The script's shebang is the venv python with our deps.
DLT_ENTRYPOINT="/layers/google.python.uv/uv-dependencies/.venv/bin/dlt-gcp-demo"
# commands = the CLI args as a JSON array (entrypoint is already dlt-gcp-demo). python3 JSON-encodes
# so args with spaces/special chars are safe.
CMD_JSON="$(python3 -c 'import json,sys; print(json.dumps(sys.argv[1:]))' "$@")"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "${SCRIPT_DIR}")"
source "${PROJECT_ROOT}/deploy_configs/${DEPLOY_CONFIG_FILENAME}"  # GCP_*, SERVICE_ACCOUNT_EMAIL, GCRJ_JOB_NAME, GCB_*, APP_CONFIG

# ── Reuse the Cloud Run Job's image (no separate build) ───────────────────────

IMAGE="$(gcloud run jobs describe "${GCRJ_JOB_NAME}" \
    --project="${GCP_PROJECT}" --region="${GCP_REGION}" \
    --format="value(spec.template.spec.template.spec.containers[0].image)" 2>/dev/null || true)"
if [[ -z "${IMAGE}" ]]; then
    echo "Error: could not resolve the image for Cloud Run Job '${GCRJ_JOB_NAME}'."
    echo "Deploy it first:  make deploy_gcrj DEPLOY_CONFIG=${DEPLOY_CONFIG_FILENAME}"
    exit 1
fi

ENV_NAME="${APP_CONFIG%.env}"
BATCH_JOB_NAME="dlt-batch-${ENV_NAME}-$(date +%Y%m%d-%H%M%S)"

echo ""
echo "  Batch job:  ${BATCH_JOB_NAME}"
echo "  Image:      ${IMAGE}"
echo "  Machine:    ${GCB_MACHINE_TYPE} (${GCB_PROVISIONING_MODEL}), ${GCB_CPU_MILLI}m CPU / ${GCB_MEMORY_MIB}MiB task"
echo "  CLI:        dlt-gcp-demo ${CLI_ARGS}"
echo "  App config: ${APP_CONFIG}"
echo ""

# ── Render the Batch job spec from the template + submit ──────────────────────
# The template (deploy_configs/cloud_batch_job.template.json) uses ${VAR} placeholders:
#   IMAGE/DLT_ENTRYPOINT/CMD_JSON (entrypoint = console script's full path — the image default is
#   the web server; commands = CLI args as a JSON array), APP_CONFIG, and the GCB_*/SA settings from
#   the deploy config. string.Template.substitute fills them (erroring loudly on any missing var) and
#   json.loads validates the result before it reaches gcloud. installOpsAgent + logsPolicy
#   CLOUD_LOGGING land the run's output (incl. the logged PipelineRunResult jsonPayload) in Cloud Logging.

TEMPLATE_FILE="${PROJECT_ROOT}/deploy_configs/${GCB_JOB_TEMPLATE:-cloud_batch_job.template.json}"
if [[ ! -f "${TEMPLATE_FILE}" ]]; then
    echo "Error: Batch job template not found: ${TEMPLATE_FILE}"
    exit 1
fi

export IMAGE DLT_ENTRYPOINT CMD_JSON APP_CONFIG SERVICE_ACCOUNT_EMAIL \
    GCB_CPU_MILLI GCB_MEMORY_MIB GCB_MAX_RETRY GCB_TASK_TIMEOUT GCB_MACHINE_TYPE GCB_PROVISIONING_MODEL
JOB_SPEC="$(python3 -c '
import json, os, string, sys
rendered = string.Template(open(sys.argv[1]).read()).substitute(os.environ)
json.dump(json.loads(rendered), sys.stdout)  # validate: fail here (not mid-submit) on bad JSON
' "${TEMPLATE_FILE}")"

printf '%s' "${JOB_SPEC}" | gcloud batch jobs submit "${BATCH_JOB_NAME}" \
    --project="${GCP_PROJECT}" \
    --location="${GCP_REGION}" \
    --config=-

echo ""
echo "Submitted. Batch queues -> provisions a VM -> runs -> tears down (async). Track it with:"
echo "  gcloud batch jobs describe ${BATCH_JOB_NAME} --location=${GCP_REGION} --project=${GCP_PROJECT} --format='value(status.state)'"
echo "  gcloud logging read 'labels.job_uid!=\"\" AND resource.type=\"batch.googleapis.com/Job\"' --project=${GCP_PROJECT} --freshness=1h"
