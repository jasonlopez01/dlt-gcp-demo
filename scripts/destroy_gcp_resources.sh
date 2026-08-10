#!/usr/bin/env bash

# Tear down every GCP resource this project creates for one environment.
#
# The inverse of deploy_cloud_run.sh / deploy_cloud_run_job.sh / create_*.sh. Deletes, in order:
#   1. Cloud Tasks queue      (first, so in-flight backfill chunks stop hitting the service)
#   2. Cloud Run service      (GCR_SERVICE_NAME)
#   3. Cloud Run job          (GCRJ_JOB_NAME)
#   4. Cloud Batch jobs       (the dlt-batch-<env>-* runs submitted by submit_cloud_batch_job.sh)
#   5. BigQuery datasets      (one per registered pipeline, plus dlt's _staging companions)
#   6. GCS staging bucket     (BIGQUERY_STAGING_BUCKET, contents included)
#   7. Artifact Registry      (the buildpack images for this service/job only)
#   8. Runtime service account (opt-in, --delete-service-account — see below)
#
# Out of scope by design: the GCP project itself, the separate demo-data-api services, and the
# Secret Manager secrets. None are created by this repo.
#
# Safety model — this deletes loaded data irreversibly, so:
#   - Nothing is assumed to exist: every resource is probed first, and the plan lists only what is
#     really there. An already-torn-down env is a no-op, not a pile of errors.
#   - BigQuery datasets come from the pipeline *registry*, never a `*_<env>` wildcard. The project
#     holds datasets from other services (e.g. demo_data_api_prod, from the separate demo-data-api)
#     whose names would match such a wildcard. Only registry-derived names are ever considered.
#   - The plan is printed and confirmed before anything is touched.
#   - The service account is shared by every env that names it (stage and prod both use
#     dlt-demo@), so it is NOT env-scoped and never deleted by default. --delete-service-account
#     opts in, and even then it is skipped if another env still has live resources using it.
#
# Usage:
#   ./scripts/destroy_gcp_resources.sh <deploy_config_file> [--dry-run] [--yes]
#                                      [--delete-service-account]
#
#   --dry-run                   Print the plan and exit without deleting (safe to run anytime).
#   --yes                       Skip the interactive confirmation (for scripted teardown).
#   --delete-service-account    Also delete SERVICE_ACCOUNT_EMAIL, after stripping its IAM
#                               bindings (project roles, secret accessors, run.invoker grants).
#                               Removing those bindings first avoids leaving dangling
#                               `deleted:serviceAccount:...` principals in the policies. The
#                               secrets and services themselves are left untouched.
#
# Examples:
#   ./scripts/destroy_gcp_resources.sh stage.deploy.env --dry-run
#   ./scripts/destroy_gcp_resources.sh stage.deploy.env
#   ./scripts/destroy_gcp_resources.sh prod.deploy.env --delete-service-account
#
# Requirements:
#   - gcloud + bq CLIs installed and authenticated
#   - uv sync'd venv (the dataset list is read from the registry; see the safety note above)

set -euo pipefail

# ── Args ──────────────────────────────────────────────────────────────────────

DEPLOY_CONFIG_FILENAME=""
DRY_RUN=false
ASSUME_YES=false
DELETE_SA=false

for arg in "$@"; do
    case "${arg}" in
        --dry-run) DRY_RUN=true ;;
        --yes | -y) ASSUME_YES=true ;;
        --delete-service-account | --delete-sa) DELETE_SA=true ;;
        -*)
            echo "Error: unknown flag '${arg}'." >&2
            exit 1
            ;;
        *)
            if [[ -n "${DEPLOY_CONFIG_FILENAME}" ]]; then
                echo "Error: unexpected extra argument '${arg}'." >&2
                exit 1
            fi
            DEPLOY_CONFIG_FILENAME="${arg}"
            ;;
    esac
done

if [[ -z "${DEPLOY_CONFIG_FILENAME}" ]]; then
    echo "Error: deploy config file required."
    echo "Usage: $0 <deploy_env_file> [--dry-run] [--yes] [--delete-service-account]"
    echo "Example: $0 stage.deploy.env --dry-run"
    exit 1
fi

# ── Paths + config ────────────────────────────────────────────────────────────

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "${SCRIPT_DIR}")"
DEPLOY_ENV_FILE="${PROJECT_ROOT}/deploy_configs/${DEPLOY_CONFIG_FILENAME}"

if [[ ! -f "${DEPLOY_ENV_FILE}" ]]; then
    echo "Error: Deploy config not found at ${DEPLOY_ENV_FILE}"
    exit 1
fi

source "${DEPLOY_ENV_FILE}"                                                 # GCP_*, GCR_*, GCRJ_*, APP_CONFIG
source "${PROJECT_ROOT}/src/dlt_gcp_demo/config/app_configs/${APP_CONFIG}"  # APP_ENV, BIGQUERY_*, CLOUD_TASKS_*

: "${GCP_PROJECT:?"GCP_PROJECT not set in ${DEPLOY_CONFIG_FILENAME}"}"
: "${GCP_REGION:?"GCP_REGION not set in ${DEPLOY_CONFIG_FILENAME}"}"
: "${APP_ENV:?"APP_ENV not set in ${APP_CONFIG}"}"

BQ_PROJECT="${BIGQUERY_PROJECT:-${GCP_PROJECT}}"
TASKS_LOCATION="${CLOUD_TASKS_LOCATION:-${GCP_REGION}}"

# ── Discover what actually exists ─────────────────────────────────────────────
# Each probe appends to a plan array. Only resources that exist are ever listed or deleted.

echo "Inspecting ${GCP_PROJECT} for '${APP_ENV}' resources..."

DEL_QUEUE=""
if [[ -n "${CLOUD_TASKS_QUEUE:-}" ]] &&
    gcloud tasks queues describe "${CLOUD_TASKS_QUEUE}" \
        --location="${TASKS_LOCATION}" --project="${GCP_PROJECT}" >/dev/null 2>&1; then
    DEL_QUEUE="${CLOUD_TASKS_QUEUE}"
fi

DEL_SERVICE=""
if [[ -n "${GCR_SERVICE_NAME:-}" ]] &&
    gcloud run services describe "${GCR_SERVICE_NAME}" \
        --region="${GCP_REGION}" --project="${GCP_PROJECT}" >/dev/null 2>&1; then
    DEL_SERVICE="${GCR_SERVICE_NAME}"
fi

DEL_JOB=""
if [[ -n "${GCRJ_JOB_NAME:-}" ]] &&
    gcloud run jobs describe "${GCRJ_JOB_NAME}" \
        --region="${GCP_REGION}" --project="${GCP_PROJECT}" >/dev/null 2>&1; then
    DEL_JOB="${GCRJ_JOB_NAME}"
fi

# Batch jobs are one-off submissions named dlt-batch-<env>-<timestamp> (submit_cloud_batch_job.sh).
# They persist after completion, so a teardown has to sweep them by that prefix.
BATCH_JOBS=()
while IFS= read -r job; do
    [[ -n "${job}" ]] && BATCH_JOBS+=("${job##*/}")
done < <(gcloud batch jobs list \
    --project="${GCP_PROJECT}" --location="${GCP_REGION}" \
    --filter="name:dlt-batch-${APP_ENV}-" --format="value(name)" 2>/dev/null || true)

# BigQuery datasets: registry names only (see safety note in the header), each with the env suffix
# applied by base.dataset_name(), plus dlt's `<dataset>_staging` companion used for merge loads.
if ! PIPELINE_NAMES="$(cd "${PROJECT_ROOT}" && APP_CONFIG_FILE="${APP_CONFIG}" uv run --quiet python -c '
from dlt_gcp_demo.dlt.registry import list_pipelines
print("\n".join(s.name for s in list_pipelines()))
' 2>/dev/null)" || [[ -z "${PIPELINE_NAMES}" ]]; then
    echo "Error: could not read the pipeline registry, so the dataset list cannot be derived." >&2
    echo "Run 'make setup' first. (Refusing to fall back to a '*_${APP_ENV}' wildcard: it would" >&2
    echo "match datasets owned by other services in this project.)" >&2
    exit 1
fi

DEL_DATASETS=()
while IFS= read -r name; do
    [[ -z "${name}" ]] && continue
    for ds in "${name}_${APP_ENV}" "${name}_${APP_ENV}_staging"; do
        if bq --project_id="${BQ_PROJECT}" show --dataset "${BQ_PROJECT}:${ds}" >/dev/null 2>&1; then
            DEL_DATASETS+=("${ds}")
        fi
    done
done <<<"${PIPELINE_NAMES}"

DEL_BUCKET=""
if [[ -n "${BIGQUERY_STAGING_BUCKET:-}" ]] &&
    gcloud storage buckets describe "${BIGQUERY_STAGING_BUCKET}" \
        --project="${GCP_PROJECT}" >/dev/null 2>&1; then
    DEL_BUCKET="${BIGQUERY_STAGING_BUCKET}"
fi

# Buildpack images live in the shared `cloud-run-source-deploy` repo, which other services in this
# project also use. Delete only the packages named after this env's service/job — never the repo.
AR_HOST="${GCP_REGION}-docker.pkg.dev"
AR_REPO="${AR_HOST}/${GCP_PROJECT}/cloud-run-source-deploy"
DEL_IMAGES=()
for img in "${GCR_SERVICE_NAME:-}" "${GCRJ_JOB_NAME:-}"; do
    [[ -z "${img}" ]] && continue
    # Same name for service and job in some configs; don't queue it twice.
    [[ " ${DEL_IMAGES[*]:-} " == *" ${AR_REPO}/${img} "* ]] && continue
    if gcloud artifacts docker images list "${AR_REPO}/${img}" \
        --project="${GCP_PROJECT}" --limit=1 --format="value(package)" 2>/dev/null | grep -q .; then
        DEL_IMAGES+=("${AR_REPO}/${img}")
    fi
done

# Emit `<config>|<service>|<job>` for every *other* deploy config naming the given service account.
# Each config is sourced in a subshell so its vars never leak into this run's.
other_configs_sharing_sa() {
    local sa="$1" cfg
    for cfg in "${PROJECT_ROOT}"/deploy_configs/*.deploy.env; do
        [[ -f "${cfg}" ]] || continue
        [[ "$(basename "${cfg}")" == "${DEPLOY_CONFIG_FILENAME}" ]] && continue
        bash -c '
            source "$1" >/dev/null 2>&1 || exit 0
            [[ "${SERVICE_ACCOUNT_EMAIL:-}" == "$2" ]] || exit 0
            printf "%s|%s|%s\n" "$(basename "$1")" "${GCR_SERVICE_NAME:-}" "${GCRJ_JOB_NAME:-}"
        ' _ "${cfg}" "${sa}"
    done
}

# Service account (opt-in). Shared across environments, so before queueing it for deletion, check
# every *other* deploy config that names the same SA and see whether its service/job is still live.
# Tearing prod's identity out from under a running stage is the failure mode being prevented here.
DEL_SA=""
SA_BLOCKERS=()
SA_PROJECT_ROLES=()
SA_SECRET_GRANTS=()
SA_RUN_GRANTS=()

if [[ "${DELETE_SA}" == true ]]; then
    if [[ -z "${SERVICE_ACCOUNT_EMAIL:-}" ]]; then
        echo "Warning: --delete-service-account given but SERVICE_ACCOUNT_EMAIL is unset; skipping." >&2
    elif ! gcloud iam service-accounts describe "${SERVICE_ACCOUNT_EMAIL}" \
        --project="${GCP_PROJECT}" >/dev/null 2>&1; then
        echo "Service account ${SERVICE_ACCOUNT_EMAIL} does not exist; skipping."
    else
        DEL_SA="${SERVICE_ACCOUNT_EMAIL}"

        while IFS='|' read -r other_cfg other_svc other_job; do
            [[ -z "${other_cfg}" ]] && continue
            live=""
            if [[ -n "${other_svc}" ]] && gcloud run services describe "${other_svc}" \
                --region="${GCP_REGION}" --project="${GCP_PROJECT}" >/dev/null 2>&1; then
                live="service ${other_svc}"
            elif [[ -n "${other_job}" ]] && gcloud run jobs describe "${other_job}" \
                --region="${GCP_REGION}" --project="${GCP_PROJECT}" >/dev/null 2>&1; then
                live="job ${other_job}"
            fi
            [[ -n "${live}" ]] && SA_BLOCKERS+=("${other_cfg} (${live} still deployed)")
        done < <(other_configs_sharing_sa "${DEL_SA}")

        if [[ ${#SA_BLOCKERS[@]} -gt 0 ]]; then
            DEL_SA=""  # another env still depends on it — drop it from the plan
        else
            # Collect bindings so they can be revoked before the delete, leaving no dangling
            # `deleted:serviceAccount:` principals behind in any policy.
            while IFS= read -r role; do
                [[ -n "${role}" ]] && SA_PROJECT_ROLES+=("${role}")
            done < <(gcloud projects get-iam-policy "${GCP_PROJECT}" \
                --flatten="bindings[].members" \
                --filter="bindings.members:serviceAccount:${DEL_SA}" \
                --format="value(bindings.role)" 2>/dev/null || true)

            # Secret ids come from the app config, so this tracks whatever the env actually uses.
            for secret in "${MARKETSTACK_API_KEY_SECRET:-}" \
                "${SHOPIFY_CLIENT_ID_SECRET:-}" "${SHOPIFY_CLIENT_SECRET_SECRET:-}" \
                "${SPOTIFY_CLIENT_ID_SECRET:-}" "${SPOTIFY_CLIENT_SECRET_SECRET:-}"; do
                [[ -z "${secret}" ]] && continue
                while IFS= read -r role; do
                    [[ -n "${role}" ]] && SA_SECRET_GRANTS+=("${secret}|${role}")
                done < <(gcloud secrets get-iam-policy "${secret}" --project="${GCP_PROJECT}" \
                    --flatten="bindings[].members" \
                    --filter="bindings.members:serviceAccount:${DEL_SA}" \
                    --format="value(bindings.role)" 2>/dev/null || true)
            done

            # run.invoker grants on services this SA calls (e.g. demo-data-api). The services stay;
            # only this SA's access to them is revoked. Services already queued for deletion above
            # are skipped — their policy dies with them.
            while IFS= read -r svc; do
                [[ -z "${svc}" ]] && continue
                [[ "${svc}" == "${DEL_SERVICE}" ]] && continue
                while IFS= read -r role; do
                    [[ -n "${role}" ]] && SA_RUN_GRANTS+=("${svc}|${role}")
                done < <(gcloud run services get-iam-policy "${svc}" \
                    --region="${GCP_REGION}" --project="${GCP_PROJECT}" \
                    --flatten="bindings[].members" \
                    --filter="bindings.members:serviceAccount:${DEL_SA}" \
                    --format="value(bindings.role)" 2>/dev/null || true)
            done < <(gcloud run services list --region="${GCP_REGION}" --project="${GCP_PROJECT}" \
                --format="value(metadata.name)" 2>/dev/null || true)
        fi
    fi
fi

# ── Plan ──────────────────────────────────────────────────────────────────────

TOTAL=$((${#BATCH_JOBS[@]} + ${#DEL_DATASETS[@]} + ${#DEL_IMAGES[@]}))
[[ -n "${DEL_SA}" ]] && TOTAL=$((TOTAL + 1))
[[ -n "${DEL_QUEUE}" ]] && TOTAL=$((TOTAL + 1))
[[ -n "${DEL_SERVICE}" ]] && TOTAL=$((TOTAL + 1))
[[ -n "${DEL_JOB}" ]] && TOTAL=$((TOTAL + 1))
[[ -n "${DEL_BUCKET}" ]] && TOTAL=$((TOTAL + 1))

echo ""
echo "────────────────────────────────────────────────────────────────────"
echo "  DESTROY PLAN — env '${APP_ENV}' in ${GCP_PROJECT} (${GCP_REGION})"
echo "────────────────────────────────────────────────────────────────────"

if [[ ${TOTAL} -eq 0 ]]; then
    echo "  Nothing to delete — no matching resources exist."
    echo "────────────────────────────────────────────────────────────────────"
    exit 0
fi

[[ -n "${DEL_QUEUE}" ]] && echo "  Cloud Tasks queue    ${DEL_QUEUE} (${TASKS_LOCATION})"
[[ -n "${DEL_SERVICE}" ]] && echo "  Cloud Run service    ${DEL_SERVICE}"
[[ -n "${DEL_JOB}" ]] && echo "  Cloud Run job        ${DEL_JOB}"
[[ ${#BATCH_JOBS[@]} -gt 0 ]] && echo "  Cloud Batch jobs     ${#BATCH_JOBS[@]} × dlt-batch-${APP_ENV}-*"
for ds in "${DEL_DATASETS[@]:-}"; do
    [[ -n "${ds}" ]] && echo "  BigQuery dataset     ${BQ_PROJECT}:${ds}  (all tables)"
done
[[ -n "${DEL_BUCKET}" ]] && echo "  GCS bucket           ${DEL_BUCKET} (and all objects)"
for img in "${DEL_IMAGES[@]:-}"; do
    [[ -n "${img}" ]] && echo "  Artifact Registry    ${img} (all versions)"
done
if [[ -n "${DEL_SA}" ]]; then
    echo "  Service account      ${DEL_SA}"
    for role in "${SA_PROJECT_ROLES[@]:-}"; do
        [[ -n "${role}" ]] && echo "    ↳ revoke project    ${role}"
    done
    for grant in "${SA_SECRET_GRANTS[@]:-}"; do
        [[ -n "${grant}" ]] && echo "    ↳ revoke secret     ${grant%%|*} (${grant##*|})"
    done
    for grant in "${SA_RUN_GRANTS[@]:-}"; do
        [[ -n "${grant}" ]] && echo "    ↳ revoke run        ${grant%%|*} (${grant##*|})"
    done
fi

echo "────────────────────────────────────────────────────────────────────"
if [[ ${#SA_BLOCKERS[@]} -gt 0 ]]; then
    echo "  NOTE: ${SERVICE_ACCOUNT_EMAIL} is KEPT — it is shared with:"
    for blocker in "${SA_BLOCKERS[@]}"; do
        echo "          ${blocker}"
    done
    echo "        Tear that env down first, then rerun with --delete-service-account."
    echo "────────────────────────────────────────────────────────────────────"
fi
echo "  ${TOTAL} resource(s). This is IRREVERSIBLE — loaded data is not recoverable."
echo "────────────────────────────────────────────────────────────────────"
echo ""

if [[ "${DRY_RUN}" == true ]]; then
    echo "Dry run — nothing was deleted."
    exit 0
fi

if [[ "${ASSUME_YES}" != true ]]; then
    read -r -p "Type the environment name ('${APP_ENV}') to confirm: " REPLY_ENV
    if [[ "${REPLY_ENV}" != "${APP_ENV}" ]]; then
        echo "Aborted — got '${REPLY_ENV}', expected '${APP_ENV}'. Nothing was deleted."
        exit 1
    fi
fi

# ── Delete ────────────────────────────────────────────────────────────────────
# Best-effort past this point: a failure on one resource shouldn't strand the rest (a partial
# teardown is the worst outcome — it leaves live infra behind). Failures are counted and reported.

FAILURES=0
run_step() {
    local label="$1"
    shift
    echo "  ${label}"
    if ! "$@" >/dev/null 2>&1; then
        echo "    FAILED — ${label}" >&2
        FAILURES=$((FAILURES + 1))
    fi
}

echo ""
echo "Destroying..."

if [[ -n "${DEL_QUEUE}" ]]; then
    run_step "Cloud Tasks queue ${DEL_QUEUE}" \
        gcloud tasks queues delete "${DEL_QUEUE}" \
        --location="${TASKS_LOCATION}" --project="${GCP_PROJECT}" --quiet
fi

if [[ -n "${DEL_SERVICE}" ]]; then
    run_step "Cloud Run service ${DEL_SERVICE}" \
        gcloud run services delete "${DEL_SERVICE}" \
        --region="${GCP_REGION}" --project="${GCP_PROJECT}" --quiet
fi

if [[ -n "${DEL_JOB}" ]]; then
    run_step "Cloud Run job ${DEL_JOB}" \
        gcloud run jobs delete "${DEL_JOB}" \
        --region="${GCP_REGION}" --project="${GCP_PROJECT}" --quiet
fi

for job in "${BATCH_JOBS[@]:-}"; do
    [[ -z "${job}" ]] && continue
    run_step "Cloud Batch job ${job}" \
        gcloud batch jobs delete "${job}" \
        --location="${GCP_REGION}" --project="${GCP_PROJECT}" --quiet
done

for ds in "${DEL_DATASETS[@]:-}"; do
    [[ -z "${ds}" ]] && continue
    run_step "BigQuery dataset ${ds}" \
        bq --project_id="${BQ_PROJECT}" rm --recursive --force --dataset "${BQ_PROJECT}:${ds}"
done

if [[ -n "${DEL_BUCKET}" ]]; then
    # Objects first: `buckets delete` refuses a non-empty bucket. An empty bucket makes the
    # object sweep a no-op error, hence the `|| true`.
    echo "  GCS objects in ${DEL_BUCKET}"
    gcloud storage rm --recursive "${DEL_BUCKET}/**" --project="${GCP_PROJECT}" >/dev/null 2>&1 || true
    run_step "GCS bucket ${DEL_BUCKET}" \
        gcloud storage buckets delete "${DEL_BUCKET}" --project="${GCP_PROJECT}" --quiet
fi

for img in "${DEL_IMAGES[@]:-}"; do
    [[ -z "${img}" ]] && continue
    run_step "Artifact Registry ${img}" \
        gcloud artifacts docker images delete "${img}" \
        --project="${GCP_PROJECT}" --delete-tags --quiet
done

# Service account last: everything above runs as this identity, so revoking it earlier could make
# the preceding deletes fail. Bindings are revoked before the account itself, otherwise the
# policies keep `deleted:serviceAccount:...?uid=` tombstones that have to be cleaned by hand.
if [[ -n "${DEL_SA}" ]]; then
    for role in "${SA_PROJECT_ROLES[@]:-}"; do
        [[ -z "${role}" ]] && continue
        run_step "Revoke project ${role}" \
            gcloud projects remove-iam-policy-binding "${GCP_PROJECT}" \
            --member="serviceAccount:${DEL_SA}" --role="${role}" --condition=None --quiet
    done

    for grant in "${SA_SECRET_GRANTS[@]:-}"; do
        [[ -z "${grant}" ]] && continue
        run_step "Revoke secret ${grant%%|*} ${grant##*|}" \
            gcloud secrets remove-iam-policy-binding "${grant%%|*}" --project="${GCP_PROJECT}" \
            --member="serviceAccount:${DEL_SA}" --role="${grant##*|}" --condition=None --quiet
    done

    for grant in "${SA_RUN_GRANTS[@]:-}"; do
        [[ -z "${grant}" ]] && continue
        run_step "Revoke run ${grant%%|*} ${grant##*|}" \
            gcloud run services remove-iam-policy-binding "${grant%%|*}" \
            --region="${GCP_REGION}" --project="${GCP_PROJECT}" \
            --member="serviceAccount:${DEL_SA}" --role="${grant##*|}" --quiet
    done

    run_step "Service account ${DEL_SA}" \
        gcloud iam service-accounts delete "${DEL_SA}" --project="${GCP_PROJECT}" --quiet
fi

# ── Report ────────────────────────────────────────────────────────────────────

echo ""
if [[ ${FAILURES} -gt 0 ]]; then
    echo "Finished with ${FAILURES} failure(s) — rerun to retry, or check the errors above."
    exit 1
fi

echo "Done. Environment '${APP_ENV}' is torn down."
echo "Re-create it with: make deploy_gcr DEPLOY_CONFIG=${DEPLOY_CONFIG_FILENAME}"
