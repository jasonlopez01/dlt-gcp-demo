"""Shared building blocks for dlt pipelines.

Holds the low-level pieces every pipeline reuses:
- the standard run-result model (`PipelineRunResult`) and pipeline callable types,
- config-driven destination resolution (DuckDB locally, BigQuery in the cloud),
- env-suffixed dataset naming.
"""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal

import dlt
from dlt.common.configuration.specs.gcp_credentials import GcpDefaultCredentials
from pydantic import AfterValidator, BaseModel, ConfigDict, Field, field_validator

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.config.gcp_env import GCP_ENV_DATA
from dlt_gcp_demo.utils.gcp_auth.service_account import get_credentials

# Supported dlt destination types (validated wherever a destination is recorded).
DestinationType = Literal["duckdb", "bigquery"]
# A float rounded to 2 decimals on assignment (pydantic has no native float-rounding constraint;
# AfterValidator is the idiomatic way to transform a value).
RoundedSeconds = Annotated[float, AfterValidator(lambda v: round(v, 2))]
# Cursor cadence of an incremental pipeline. Non-None => the pipeline is backfillable (accepts an
# explicit start/end window); the value documents the natural cadence (daily vs hourly). Reference /
# forecast pipelines leave this None and reject a window.
Grain = Literal["day", "hour"]


@dataclass(frozen=True)
class LoadWindow:
    """An explicit backfill window (Mode 2). Times are tz-aware UTC; date-grain sources truncate.

    `start` is required (a backfill must have a lower bound); `end` is optional — sources fill in
    their natural default end (now, or the archive availability boundary) when it's None.

    `end` is an exclusive instant. Date-grain sources truncate it to a day (so a date-only end still
    includes that day), but hour-grain sources compare against the exact instant — so a date-only end
    (midnight UTC) excludes the named day. Pass a timestamp to include it.
    """

    start: datetime
    end: datetime | None = None


@dataclass(frozen=True)
class RunParams:
    """Per-run knobs passed from the CLI/API into a pipeline's source factory.

    This is the extensible run boundary: new run-time options become fields here rather than new
    positional args threaded through every source. `window=None` selects Mode 1 (scheduled
    incremental, cursor-driven); a `LoadWindow` selects Mode 2 (explicit backfill).
    """

    row_limit: int | None = None
    window: LoadWindow | None = None
    resources: tuple[str, ...] | None = None  # run only these resources of the pipeline (None = all)


def parse_datetime(value: str) -> datetime:
    """Parse a 'YYYY-MM-DD' date or a full ISO 8601 timestamp into a tz-aware UTC datetime.

    Shared by `parse_window` (CLI/API input) and the incremental sources (stored cursor strings),
    so cursor parsing and window parsing can't drift.
    """
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def parse_window(start: str | None, end: str | None) -> LoadWindow | None:
    """Build a `LoadWindow` from CLI/API strings, or None for a scheduled incremental run.

    Both None -> None (Mode 1). `start` is required whenever a window is requested; `end` is
    optional and must be on or after `start`. Raises ValueError on invalid input.
    """
    if start is None and end is None:
        return None
    if start is None:
        raise ValueError("start is required when end is provided.")
    window = LoadWindow(start=parse_datetime(start), end=parse_datetime(end) if end else None)
    if window.end and window.end < window.start:
        raise ValueError("end must be on or after start.")
    return window


def resolve_load_window(
    *,
    cursor: datetime | None,
    lookback_days: int,
    default_start: datetime,
    default_end: datetime,
    window: LoadWindow | None,
) -> tuple[datetime, datetime]:
    """Resolve the [start, end] datetimes to fetch — the single branch shared by both run modes.

    - Mode 2 (explicit `window`): load exactly the window, bypassing the lookback subtraction.
    - Mode 1 (a stored `cursor`): resume from `cursor - lookback_days`, clamped to `default_start`.
    - First run (no cursor): the full default backfill window.
    """
    if window:
        return window.start, window.end or default_end
    if cursor:
        return max(cursor - timedelta(days=lookback_days), default_start), default_end
    return default_start, default_end


class PipelineRunResult(BaseModel):
    """Structured summary of a single pipeline run, for CLI/API handlers to render/serialize.

    Self-normalizing: `destination` defaults to the configured destination, `row_counts` drops
    dlt's internal (`_dlt*`) tables, and `duration_sec` is rounded — so callers can construct it
    directly with raw values.
    """

    pipeline_name: str = Field(description="Registry name of the pipeline that ran.")
    destination: DestinationType = Field(
        default_factory=lambda: APP_CONFIG.PIPELINE_DESTINATION,
        description="dlt destination the data was loaded to.",
    )
    dataset: str = Field(description="Destination dataset/schema name (env-suffixed).")
    row_limit: int | None = Field(description="Per-resource record cap applied; None for a full load.")
    duration_sec: RoundedSeconds = Field(description="Wall-clock duration of the load, in seconds.")
    row_counts: dict[str, int] = Field(description="Rows loaded per table this run (excludes dlt internal tables).")
    validation_passed: bool | None = Field(description="Count-validation outcome; None when validation was skipped.")
    load_ids: list[str] = Field(description="dlt load package ids produced by the run.")
    window_start: datetime | None = Field(
        default=None, description="Requested backfill window start (Mode 2); None for a scheduled incremental run."
    )
    window_end: datetime | None = Field(
        default=None, description="Requested backfill window end; None means the source's default end (now)."
    )

    @field_validator("row_counts")
    @classmethod
    def _drop_internal_tables(cls, v: dict[str, int]) -> dict[str, int]:
        """Exclude dlt's internal (`_dlt*`) tables from reported row counts."""
        return {t: n for t, n in v.items() if not t.startswith("_dlt")}


# A pipeline's source factory: builds its dlt source for a given run's params (row_limit + window).
SourceFn = Callable[["RunParams"], object]
# Post-load validation: receives the pipeline after the load, so it can query the destination and/or
# write audit tables (e.g. reconcile row counts against a source-of-truth). Raises on failure.
ValidateFn = Callable[[dlt.Pipeline], None]
# Pre-load gate: receives the normalized row counts (table -> rows for this batch) and raises to
# reject the batch, so bad data is dropped before it reaches the destination. Must be resource-agnostic
# when used with isolate_resources (it runs per resource, seeing only that resource's counts).
GateFn = Callable[[dict[str, int]], None]


class PipelineSpec(BaseModel):
    """Declarative description of a runnable pipeline, consumed by `registry.run_pipeline`."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    name: str = Field(description="Short registry name; also the dataset prefix.")
    description: str = Field(description="One-line description for listings.")
    source: SourceFn = Field(description="Builds the dlt source for a given run's RunParams.")
    pipeline_name: str = Field(description="dlt pipeline name.")
    db_name: str = Field(description="Local DuckDB filename (ignored for BigQuery).")
    refresh: str | None = Field(default="drop_resources", description="dlt refresh mode for the run.")
    isolate_resources: bool = Field(
        default=False,
        description="Run each resource as its own load package so one resource's failure doesn't block "
        "the others (only for pipelines with independent resources; loses cross-resource atomicity).",
    )
    grain: Grain | None = Field(
        default=None,
        description="Cursor cadence for incremental pipelines (day/hour). Non-None means the pipeline "
        "accepts an explicit start/end backfill window; None (reference/forecast) rejects one.",
    )
    lookback_days: int = Field(
        default=0,
        description="Incremental pipelines only: re-fetch this many days before the cursor each run "
        "so `merge` re-applies late-arriving / corrected data (0 = boundary only). The source honors "
        "it; the generic runner ignores it.",
    )
    loader_file_format: str = Field(
        default="parquet",
        description="Staged-load file format when a staging destination is active (parquet is most "
        "efficient; use jsonl for pipelines with json/nested columns, which BigQuery can't load "
        "from parquet). Ignored without staging.",
    )
    gate_fn: GateFn | None = Field(
        default=None,
        description="Optional pre-load gate on the normalized row counts; raises to reject the batch "
        "before it loads (bad data never lands). Skipped when row_limit caps the data.",
    )
    validate_fn: ValidateFn | None = Field(
        default=None,
        description="Optional post-load validation; receives the pipeline to query the destination / "
        "write audit tables, and raises on failure. Skipped when row_limit caps the data.",
    )


def dataset_name(name: str) -> str:
    """Env-suffixed dataset name so environments never collide (e.g. pokemon_stage)."""
    return f"{name}_{APP_CONFIG.APP_ENV}"


def _bigquery_credentials() -> GcpDefaultCredentials | None:
    """Resolve BigQuery credentials.

    Deployed: return None so dlt resolves ADC / Workload Identity automatically.
    Local/dev: impersonate the configured service account so the local run uses the same
    identity it will have in the cloud — no key files. GcpDefaultCredentials wraps a native
    google Credentials object (incl. impersonated) via parse_native_representation, and dlt's
    bigquery destination uses its to_native_credentials() to build the client.
    """
    if GCP_ENV_DATA.IS_DEPLOYED or not APP_CONFIG.BIGQUERY_SERVICE_ACCOUNT:
        return None
    native = get_credentials(target_service_account=APP_CONFIG.BIGQUERY_SERVICE_ACCOUNT)
    creds = GcpDefaultCredentials()
    creds.parse_native_representation(native)
    creds.project_id = APP_CONFIG.BIGQUERY_PROJECT or GCP_ENV_DATA.GCP_PROJECT or creds.project_id
    return creds


def resolve_destination(db_name: str):
    """Build the dlt destination from APP_CONFIG: BigQuery in the cloud, DuckDB locally.

    db_name: filename for the local DuckDB file (ignored for BigQuery).
    """
    if APP_CONFIG.PIPELINE_DESTINATION == "bigquery":
        return dlt.destinations.bigquery(
            credentials=_bigquery_credentials(),
            location=APP_CONFIG.BIGQUERY_LOCATION,
        )
    return dlt.destinations.duckdb(f"{APP_CONFIG.LOCAL_PIPELINES_DIR}/{db_name}")


def resolve_staging():
    """Build the dlt staging destination from APP_CONFIG, or None (no staging).

    When loading to BigQuery with a configured GCS bucket, dlt stages data as files there and
    bulk-loads into BigQuery (faster/cheaper than streaming inserts). Reuses the BigQuery
    credentials so GCS and BigQuery auth stay consistent.
    """
    if APP_CONFIG.PIPELINE_DESTINATION == "bigquery" and APP_CONFIG.BIGQUERY_STAGING_BUCKET:
        return dlt.destinations.filesystem(
            bucket_url=APP_CONFIG.BIGQUERY_STAGING_BUCKET,
            credentials=_bigquery_credentials(),
        )
    return None
