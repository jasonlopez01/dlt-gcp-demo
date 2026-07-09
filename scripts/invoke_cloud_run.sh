#!/usr/bin/env bash

# Call the deployed DLT GCP Demo Cloud Run *service* (the API) behind IAM.
#
# The service is deployed with --no-allow-unauthenticated, so every request needs a Google-signed
# identity token. This resolves the service URL from the deploy config, mints a token for the
# caller (who must hold roles/run.invoker), and curls the endpoint.
#
# Usage:
#   ./scripts/invoke_cloud_run.sh <deploy_config_file> --health
#   ./scripts/invoke_cloud_run.sh <deploy_config_file> --list
#   ./scripts/invoke_cloud_run.sh <deploy_config_file> <pipeline> [--full | --row-limit N] [--start <s>] [--end <e>]
#
# Examples:
#   ./scripts/invoke_cloud_run.sh stage.deploy.env --health
#   ./scripts/invoke_cloud_run.sh stage.deploy.env pokemon --full
#   ./scripts/invoke_cloud_run.sh stage.deploy.env stocks --start 2024-01-01 --end 2024-03-01
#
# Requirements:
#   - gcloud CLI installed and authenticated (caller has run.invoker on the service)
#   - Service already deployed (run deploy_cloud_run.sh first)
#   - Deploy config file present in deploy_configs/

set -euo pipefail

# ── Args ──────────────────────────────────────────────────────────────────────

DEPLOY_CONFIG_FILENAME=${1:-}

if [[ -z "${DEPLOY_CONFIG_FILENAME}" ]]; then
    echo "Error: deploy config argument required."
    echo "Usage: $0 <deploy_config_file> [--health | --list | <pipeline> [run flags]]"
    echo "Example: $0 stage.deploy.env pokemon --full"
    exit 1
fi
shift

# ── Build the request (method + path) from the remaining args ─────────────────

case "${1:-}" in
    --health)
        METHOD="GET"
        REQUEST_PATH="/healthcheck"
        ;;
    --list)
        METHOD="GET"
        REQUEST_PATH="/api/pipelines"
        ;;
    "" | -*)
        echo "Error: expected a pipeline name or --health / --list, got '${1:-}'."
        exit 1
        ;;
    *)
        PIPELINE_NAME=$1
        shift
        # Map run flags to query params. Values here (dates, ISO-Z timestamps, ints, bools) need no
        # url-encoding; pass timestamps as e.g. 2024-06-01T06:00:00Z (avoid '+' offsets).
        QUERY_PARAMS=()
        while [[ $# -gt 0 ]]; do
            case "$1" in
                --full) QUERY_PARAMS+=("full=true"); shift ;;
                --row-limit) QUERY_PARAMS+=("row_limit=${2:?--row-limit needs a value}"); shift 2 ;;
                --start) QUERY_PARAMS+=("start=${2:?--start needs a value}"); shift 2 ;;
                --end) QUERY_PARAMS+=("end=${2:?--end needs a value}"); shift 2 ;;
                --resource) QUERY_PARAMS+=("resource=${2:?--resource needs a value}"); shift 2 ;;
                *) echo "Error: unknown run flag '$1'."; exit 1 ;;
            esac
        done
        METHOD="POST"
        REQUEST_PATH="/api/pipelines/${PIPELINE_NAME}/runs"
        if [[ ${#QUERY_PARAMS[@]} -gt 0 ]]; then
            REQUEST_PATH="${REQUEST_PATH}?$(IFS='&'; echo "${QUERY_PARAMS[*]}")"
        fi
        ;;
esac

# ── Paths ─────────────────────────────────────────────────────────────────────

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "${SCRIPT_DIR}")"
DEPLOY_CONFIG_FILE="${PROJECT_ROOT}/deploy_configs/${DEPLOY_CONFIG_FILENAME}"

# ── Validate config file exists ───────────────────────────────────────────────

if [[ ! -f "${DEPLOY_CONFIG_FILE}" ]]; then
    echo "Error: Deploy config not found at ${DEPLOY_CONFIG_FILE}"
    exit 1
fi

# ── Load deploy config ────────────────────────────────────────────────────────

echo "Loading deploy config: ${DEPLOY_CONFIG_FILE}"
source "${DEPLOY_CONFIG_FILE}"

# ── Resolve service URL + identity token ──────────────────────────────────────

SERVICE_URL="$(gcloud run services describe "${GCR_SERVICE_NAME}" \
    --project="${GCP_PROJECT}" \
    --region="${GCP_REGION}" \
    --format="value(status.url)" 2>/dev/null || true)"

if [[ -z "${SERVICE_URL}" ]]; then
    echo "Error: could not resolve URL for service '${GCR_SERVICE_NAME}' (is it deployed?)."
    exit 1
fi

TOKEN="$(gcloud auth print-identity-token)"

# ── Confirm ───────────────────────────────────────────────────────────────────

echo ""
echo "  Service: ${GCR_SERVICE_NAME}"
echo "  Project: ${GCP_PROJECT}"
echo "  Region:  ${GCP_REGION}"
echo "  Request: ${METHOD} ${SERVICE_URL}${REQUEST_PATH}"
echo ""

# ── Invoke ────────────────────────────────────────────────────────────────────

# A synchronous pipeline run can take a while (the service runs it inline); let it run to the
# service timeout rather than curl's default. --fail-with-body surfaces non-2xx as a failing exit.
curl --silent --show-error --fail-with-body --max-time 3600 \
    --request "${METHOD}" \
    --header "Authorization: Bearer ${TOKEN}" \
    --write-out $'\nHTTP %{http_code}  (%{time_total}s)\n' \
    "${SERVICE_URL}${REQUEST_PATH}"
