"""Per-pipeline run lock: rejects overlapping runs of the same pipeline.

Overlapping runs of one pipeline race dlt's state (two extracts reading the same cursor load the
same window twice, and the second load overwrites state from the first). Runs are short and
scheduled, so the cheap answer is a lock plus fail-fast: the second run raises
`ConcurrentRunError` and the scheduler retries later.

Two backends, chosen by config:
- BigQuery destination with a staging bucket: a GCS lock object created with
  `if_generation_match=0` (atomic create-if-absent), so locks work across Cloud Run instances.
- Otherwise (local DuckDB dev): a local lock file created with O_EXCL.

Either way a stale lock (older than LOCK_TTL_SECONDS, e.g. a crashed run that never released) is
broken and re-acquired, so an orphaned lock can't wedge the schedule. The TTL comfortably exceeds
the 60-minute Cloud Run request/job-task ceiling.
"""

import os
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.config.gcp_env import GCP_ENV_DATA
from dlt_gcp_demo.config.logging_config import get_logger
from dlt_gcp_demo.utils.gcp_auth.service_account import get_credentials

logger = get_logger(__name__)

LOCK_TTL_SECONDS = 2 * 60 * 60  # break locks older than this (crashed runs)


def _lock_id(name: str) -> str:
    """Lock key: pipeline + environment, mirroring the env-suffixed dataset the run writes to.

    Environments can share a staging bucket (prod currently reuses stage's), but their runs write
    to different datasets and share no dlt state, so they must not contend on one lock.
    """
    return f"{name}_{APP_CONFIG.APP_ENV}"


class ConcurrentRunError(RuntimeError):
    """Raised when another run of the same pipeline currently holds the lock."""

    def __init__(self, name: str) -> None:
        self.name = name
        super().__init__(
            f"Pipeline {name!r} is already running (its run lock is held). Wait for it to finish or retry later."
        )


@contextmanager
def pipeline_run_lock(name: str) -> Iterator[None]:
    """Hold the run lock for `name` for the duration of the block.

    Raises ConcurrentRunError (without waiting) if another run holds it.
    """
    if APP_CONFIG.PIPELINE_DESTINATION == "bigquery" and APP_CONFIG.BIGQUERY_STAGING_BUCKET:
        yield from _gcs_lock(name)
    else:
        yield from _local_lock(name)


# ── GCS lock (deployed: works across Cloud Run instances) ──


def _storage_credentials():
    """Impersonate the configured SA locally; None (ADC / Workload Identity) when deployed."""
    if GCP_ENV_DATA.IS_DEPLOYED or not APP_CONFIG.BIGQUERY_SERVICE_ACCOUNT:
        return None
    return get_credentials(target_service_account=APP_CONFIG.BIGQUERY_SERVICE_ACCOUNT)


def _lock_blob(name: str):
    """The lock object for a pipeline, under <staging bucket>/_locks/."""
    from google.cloud import storage  # deferred: not needed for local duckdb runs

    bucket_url = APP_CONFIG.BIGQUERY_STAGING_BUCKET.removeprefix("gs://")
    bucket_name, _, prefix = bucket_url.partition("/")
    client = storage.Client(credentials=_storage_credentials(), project=APP_CONFIG.BIGQUERY_PROJECT or None)
    lock_file = f"_locks/{_lock_id(name)}.lock"
    path = f"{prefix.rstrip('/')}/{lock_file}" if prefix else lock_file
    return client.bucket(bucket_name).blob(path)


def _gcs_lock(name: str) -> Iterator[None]:
    from google.api_core.exceptions import NotFound, PreconditionFailed

    blob = _lock_blob(name)
    payload = f"locked at {datetime.now(UTC).isoformat()} by host {os.uname().nodename}"
    for attempt in ("first", "after_break"):
        try:
            # generation 0 = "only if the object does not exist": atomic create-if-absent
            blob.upload_from_string(payload, if_generation_match=0)
            break
        except PreconditionFailed:
            if attempt == "after_break" or not _break_stale_gcs_lock(blob):
                raise ConcurrentRunError(name)
    try:
        yield
    finally:
        try:
            blob.delete(if_generation_match=blob.generation)  # release only the lock we created
        except NotFound:
            logger.warning("run lock already gone at release", pipeline=name)


def _break_stale_gcs_lock(blob) -> bool:
    """Delete the existing lock if it's older than the TTL. Returns True if it was broken."""
    from google.api_core.exceptions import NotFound, PreconditionFailed

    try:
        blob.reload()
    except NotFound:
        return True  # holder released between our create attempt and now
    age = (datetime.now(UTC) - blob.updated).total_seconds()
    if age <= LOCK_TTL_SECONDS:
        return False
    logger.warning("breaking stale run lock", path=blob.name, age_seconds=int(age))
    try:
        blob.delete(if_generation_match=blob.generation)  # don't race a fresh holder
    except (NotFound, PreconditionFailed):
        pass  # someone else broke or replaced it; let the caller retry the create
    return True


# ── local file lock (dev: sequential CLI runs on one machine) ──


def _local_lock(name: str) -> Iterator[None]:
    locks_dir = os.path.join(APP_CONFIG.LOCAL_PIPELINES_DIR, ".locks")
    os.makedirs(locks_dir, exist_ok=True)
    path = os.path.join(locks_dir, f"{_lock_id(name)}.lock")
    for attempt in ("first", "after_break"):
        try:
            fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)  # atomic create-if-absent
            os.write(fd, f"locked at {datetime.now(UTC).isoformat()} pid {os.getpid()}".encode())
            os.close(fd)
            break
        except FileExistsError:
            if attempt == "after_break":
                raise ConcurrentRunError(name)
            try:
                age = datetime.now(UTC).timestamp() - os.stat(path).st_mtime
            except FileNotFoundError:
                continue  # holder released between our open and the stat; retry the create
            if age <= LOCK_TTL_SECONDS:
                raise ConcurrentRunError(name)
            logger.warning("breaking stale run lock", path=path, age_seconds=int(age))
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass
    try:
        yield
    finally:
        try:
            os.unlink(path)
        except FileNotFoundError:
            logger.warning("run lock already gone at release", pipeline=name)
