"""Shared building blocks for dlt pipelines.

Holds the low-level pieces every pipeline reuses:
- the standard run-result model (`PipelineRunResult`) and pipeline callable types,
- the backfill window primitives (`LoadWindow`, `parse_window`, `resolve_load_window`),
- the shared incremental loop (`incremental_rows`) that owns cursor state for every
  incremental source,
- config-driven destination resolution (DuckDB locally, BigQuery in the cloud),
- env-suffixed dataset naming.
"""

from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from typing import Annotated, Literal

import dlt
from dlt.common.configuration.specs.gcp_credentials import GcpDefaultCredentials
from pydantic import AfterValidator, BaseModel, ConfigDict, Field, field_validator

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.config.gcp_env import GCP_ENV_DATA
from dlt_gcp_demo.config.logging_config import get_logger
from dlt_gcp_demo.utils.gcp_auth.service_account import get_credentials

logger = get_logger(__name__)

# Supported dlt destination types (validated wherever a destination is recorded).
DestinationType = Literal["duckdb", "bigquery"]
# A float rounded to 2 decimals on assignment (pydantic has no native float-rounding constraint;
# AfterValidator is the idiomatic way to transform a value).
RoundedSeconds = Annotated[float, AfterValidator(lambda v: round(v, 2))]


@dataclass(frozen=True)
class LoadWindow:
    """An explicit backfill window: an inclusive date range in UTC.

    `start` is required (a backfill must have a lower bound); `end` is optional and sources fill
    in their natural default end (now, or an archive availability boundary) when it's None.

    Windows are whole days everywhere. Sources with timestamp cursors treat `end` as the full
    named day (through 23:59:59.999999 UTC); date-cursor sources use it directly. There is no
    sub-day backfill targeting; a scheduled incremental run plus `merge` covers partial days.
    """

    start: date
    end: date | None = None


@dataclass(frozen=True)
class RunParams:
    """Per-run knobs passed from the CLI/API into the runner.

    This is the extensible run boundary: new run-time options become fields here rather than new
    positional args threaded through every source. `window=None` selects a scheduled incremental
    run (cursor-driven); a `LoadWindow` selects an explicit backfill. `row_limit` is applied by
    the runner via `source.add_limit`, so sources never see it.
    """

    row_limit: int | None = None
    window: LoadWindow | None = None
    resources: tuple[str, ...] | None = None  # run only these resources of the pipeline (None = all)


def parse_datetime(value: str) -> datetime:
    """Parse a 'YYYY-MM-DD' date or a full ISO 8601 timestamp into a tz-aware UTC datetime.

    Shared by `parse_window` (CLI/API input) and `incremental_rows` (stored cursor strings),
    so cursor parsing and window parsing can't drift.
    """
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def parse_window(start: str | None, end: str | None) -> LoadWindow | None:
    """Build a `LoadWindow` from CLI/API strings, or None for a scheduled incremental run.

    Both None -> None (scheduled mode). `start` is required whenever a window is requested; `end`
    is optional and must be on or after `start`. Inputs are dates or ISO timestamps; timestamps
    are truncated to their UTC date (windows are whole days). Raises ValueError on invalid input.
    """
    if start is None and end is None:
        return None
    if start is None:
        raise ValueError("start is required when end is provided.")
    window = LoadWindow(start=parse_datetime(start).date(), end=parse_datetime(end).date() if end else None)
    if window.end and window.end < window.start:
        raise ValueError("end must be on or after start.")
    return window


def chunk_window(window: LoadWindow, chunk_days: int) -> list[LoadWindow]:
    """Split a backfill window into consecutive inclusive sub-windows of at most `chunk_days` days.

    Returns a single-element `[window]` when chunking doesn't apply: `chunk_days <= 0`, or the
    window has no end (an open end can't be divided). Otherwise the window is split into
    back-to-back inclusive day ranges, e.g. `chunk_days=7` over Jan 1..Jan 20 ->
    [Jan 1..Jan 7, Jan 8..Jan 14, Jan 15..Jan 20]; a span that already fits one chunk comes back
    as a single window. Each sub-window is a valid backfill window, and because loads merge on the
    primary key, running the chunks in any order loads the same rows as the whole window.
    """
    if chunk_days <= 0 or window.end is None:
        return [window]
    chunks: list[LoadWindow] = []
    start = window.start
    while start <= window.end:
        end = min(start + timedelta(days=chunk_days - 1), window.end)
        chunks.append(LoadWindow(start=start, end=end))
        start = end + timedelta(days=1)
    return chunks


def resolve_load_window(
    *,
    cursor: datetime | None,
    lookback_days: int,
    default_start: datetime,
    default_end: datetime,
    window: LoadWindow | None,
) -> tuple[datetime, datetime]:
    """Resolve the [start, end] datetimes to fetch, the single branch shared by both run modes.

    - Explicit `window`: load exactly the window (start at midnight UTC, end at end-of-day UTC so
      the named end date is included), bypassing the lookback subtraction.
    - A stored `cursor`: resume from `cursor - lookback_days`, clamped to `default_start`.
    - First run (no cursor): the full default backfill window.

    Both returned datetimes are inclusive instants; date-cursor sources take `.date()` of each.
    """
    if window:
        start = datetime.combine(window.start, time.min, tzinfo=UTC)
        end = datetime.combine(window.end, time.max, tzinfo=UTC) if window.end else default_end
        return start, end
    if cursor:
        return max(cursor - timedelta(days=lookback_days), default_start), default_end
    return default_start, default_end


def incremental_rows(
    fetch: Callable[[datetime, datetime], Iterator[dict]],
    *,
    cursor_from_row: Callable[[dict], str | None],
    default_start: datetime,
    default_end: datetime | None = None,
    lookback_days: int = 0,
    window: LoadWindow | None = None,
    state_key: str = "cursor",
) -> Iterator[dict]:
    """The one incremental loop shared by every incremental resource.

    Owns the full cursor lifecycle so sources only supply `fetch`:
    1. read the stored cursor from dlt resource state (`state_key`),
    2. resolve the [start, end] range via `resolve_load_window` (explicit window, else cursor
       minus lookback, else the default backfill),
    3. yield rows from `fetch(start, end)`, tracking the max cursor value seen,
    4. write the cursor back to state on completion.

    Cursor rules:
    - The cursor only advances (max-based), so a backfill over old data never regresses it.
    - It advances only over rows actually yielded: on a row-cap early close (`add_limit` raises
      GeneratorExit) the cursor covers exactly the yielded rows, and on an extraction error
      nothing is written (dlt rolls extract-time state back on failure anyway).
    - Values are stored as the raw cursor strings from the source (dates or ISO timestamps);
      `parse_datetime` handles both when comparing.

    `fetch` receives inclusive UTC instants; date-grain sources take `.date()` of each. It may
    yield nothing (e.g. the window sits inside an archive lag zone), which leaves the cursor
    untouched.
    """
    state = dlt.current.resource_state()
    stored: str | None = state.get(state_key)
    start_dt, end_dt = resolve_load_window(
        cursor=parse_datetime(stored) if stored else None,
        lookback_days=lookback_days,
        default_start=default_start,
        default_end=default_end or datetime.now(UTC),
        window=window,
    )

    max_raw = stored
    max_dt = parse_datetime(stored) if stored else None

    def commit() -> None:
        if max_raw is not None:
            state[state_key] = max_raw

    try:
        for row in fetch(start_dt, end_dt):
            # track the cursor BEFORE yielding: a row cap (add_limit) closes the generator at the
            # final row's yield, so code after the yield never runs for the row that hit the cap
            raw = cursor_from_row(row)
            if raw:
                dt = parse_datetime(raw)
                if max_dt is None or dt > max_dt:
                    max_dt, max_raw = dt, raw
            yield row
    except GeneratorExit:
        # closed early by a row cap: commit the cursor for the rows that were yielded
        commit()
        raise
    commit()


class PipelineRunResult(BaseModel):
    """Structured summary of a single pipeline run, for CLI/API handlers to render/serialize.

    Self-normalizing: `destination` defaults to the configured destination, `row_counts` drops
    dlt's internal (`_dlt*`) tables, and `duration_sec` is rounded, so callers can construct it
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
    validation_passed: bool | None = Field(description="Validation outcome; None when validation was skipped.")
    load_ids: list[str] = Field(description="dlt load package ids produced by the run.")
    window_start: date | None = Field(
        default=None, description="Requested backfill window start; None for a scheduled incremental run."
    )
    window_end: date | None = Field(
        default=None, description="Requested backfill window end (inclusive); None means the source's default end."
    )

    @field_validator("row_counts")
    @classmethod
    def _drop_internal_tables(cls, v: dict[str, int]) -> dict[str, int]:
        """Exclude dlt's internal (`_dlt*`) tables from reported row counts."""
        return {t: n for t, n in v.items() if not t.startswith("_dlt")}


class BackfillResult(BaseModel):
    """Summary of a chunked backfill: the per-chunk runs plus aggregates, for CLI/API rendering.

    A backfill splits its window into chunks and runs them sequentially. Chunks that fail are
    recorded in `failures` (window -> error) and don't abort the rest; `chunks_failed > 0` means a
    re-run is needed to fill the gaps (safe, since loads are idempotent).
    """

    pipeline_name: str = Field(description="Registry name of the pipeline that was backfilled.")
    window_start: date = Field(description="Overall backfill window start (inclusive).")
    window_end: date | None = Field(description="Overall backfill window end (inclusive); None = source default end.")
    chunk_days: int = Field(description="Days per chunk (0 = whole window in one run).")
    chunks_planned: int = Field(description="Number of sub-windows the window was split into.")
    chunks_succeeded: int = Field(description="Chunks that loaded successfully.")
    chunks_failed: int = Field(description="Chunks that raised (see `failures`).")
    total_rows: int = Field(description="Total rows loaded across succeeded chunks (excludes dlt internal tables).")
    total_duration_sec: RoundedSeconds = Field(description="Summed load duration across succeeded chunks, in seconds.")
    chunk_results: list[PipelineRunResult] = Field(
        default_factory=list, description="Per-chunk run results, in run order (succeeded chunks)."
    )
    failures: dict[str, str] = Field(
        default_factory=dict, description="Failed chunks: 'start..end' window -> error message."
    )


# A pipeline's source factory: builds its dlt source for a given run's params (window/resources;
# row_limit is applied by the runner via add_limit).
SourceFn = Callable[["RunParams"], object]
# Post-load validation: receives the pipeline (to query the destination / write audit tables) and
# this run's normalized row counts (table -> rows loaded). Raises on failure.
ValidateFn = Callable[[dlt.Pipeline, dict[str, int]], None]


class PipelineSpec(BaseModel):
    """Declarative description of a runnable pipeline, consumed by `registry.run_pipeline`."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    name: str = Field(description="Short registry name; also the dataset prefix.")
    description: str = Field(description="One-line description for listings.")
    source: SourceFn = Field(description="Builds the dlt source for a given run's RunParams.")
    pipeline_name: str = Field(description="dlt pipeline name.")
    db_name: str = Field(description="Local DuckDB filename (ignored for BigQuery).")
    refresh: str | None = Field(default="drop_resources", description="dlt refresh mode for the run.")
    incremental: bool = Field(
        default=False,
        description="Cursor-driven pipeline: resumes from stored state and accepts an explicit "
        "start/end backfill window. False (reference/forecast) rejects a window.",
    )
    backfill_chunk_days: int = Field(
        default=0,
        description="Default days per chunk when this pipeline is backfilled (0 = whole window in "
        "one run). A `--chunk-days` on the backfill overrides it. Only meaningful for incremental "
        "pipelines; bounds per-chunk memory/time and makes big backfills resumable.",
    )
    parallelize: bool = Field(
        default=True,
        description="Extract this source's independent resources concurrently (thread pool sized by "
        "PIPELINE_EXTRACT_WORKERS). Default on: resources are independent by design, so a "
        "multi-resource source overlaps instead of running back-to-back; single-resource sources are "
        "unaffected. Set False only when concurrency hurts (e.g. resources that share a strict "
        "rate-limit bucket, where parallel requests just add backoff).",
    )
    loader_file_format: str = Field(
        default="jsonl",
        description="Staged-load file format when a staging destination is active. jsonl (default) "
        "fits our pipelines: for narrow tables it stages smaller and BigQuery loads it faster than "
        "parquet, and it's the ONLY format BigQuery can load json columns from (nested data, e.g. "
        "pokemon). Set 'parquet' for a WIDE numeric table, where BigQuery's columnar load is ~2x "
        "faster (measured); parquet can't carry json columns. Ignored without staging.",
    )
    validate_fn: ValidateFn | None = Field(
        default=None,
        description="Optional post-load validation; receives the pipeline and this run's row "
        "counts, and raises on failure. Skipped when row_limit caps the data.",
    )


def dataset_name(name: str) -> str:
    """Env-suffixed dataset name so environments never collide (e.g. pokemon_stage)."""
    return f"{name}_{APP_CONFIG.APP_ENV}"


def write_audit_rows(pipeline: dlt.Pipeline, rows: list, table: str, loader_file_format: str | None = None) -> bool:
    """Append bookkeeping rows (audit/validation results) to `table`, without failing the run.

    Bookkeeping writes run AFTER the data load succeeded, so a failure here must not fail the
    run: dlt schema state can drift from the destination (e.g. a recreated database whose local
    schema still lists the table — dlt then sees no schema delta, skips the CREATE, and the
    append aborts chronically until state is repaired). Failures are logged loudly and the
    pending package is dropped so nothing leaks into the next run. Returns True if the write
    landed.

    Audit tables keep nested payloads as json columns (max_table_nesting=0), so staged loads
    pass loader_file_format='jsonl' (BigQuery can't load json columns from parquet).
    """
    try:
        pipeline.run(
            dlt.resource(rows, name=table, max_table_nesting=0),
            refresh=None,  # never inherit a data-load refresh: audit tables are append-only history
            write_disposition="append",
            loader_file_format=loader_file_format,
        )
        return True
    except Exception as exc:
        pipeline.drop_pending_packages()  # don't leak a half-extracted audit package
        logger.error(
            "audit write failed; the data load itself succeeded — repair the pipeline's dlt "
            "state to restore audit history",
            table=table,
            pipeline=pipeline.pipeline_name,
            error=str(exc),
        )
        return False


def _bigquery_credentials() -> GcpDefaultCredentials | None:
    """Resolve BigQuery credentials.

    Deployed: return None so dlt resolves ADC / Workload Identity automatically.
    Local/dev: impersonate the configured service account so the local run uses the same
    identity it will have in the cloud, no key files. GcpDefaultCredentials wraps a native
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
