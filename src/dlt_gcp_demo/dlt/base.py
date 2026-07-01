"""Shared building blocks for dlt pipelines.

Holds the low-level pieces every pipeline reuses:
- the standard run-result model (`PipelineRunResult`) and pipeline callable types,
- config-driven destination resolution (DuckDB locally, BigQuery in the cloud),
- env-suffixed dataset naming.
"""

from collections.abc import Callable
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

    @field_validator("row_counts")
    @classmethod
    def _drop_internal_tables(cls, v: dict[str, int]) -> dict[str, int]:
        """Exclude dlt's internal (`_dlt*`) tables from reported row counts."""
        return {t: n for t, n in v.items() if not t.startswith("_dlt")}


# A pipeline's source factory: builds its dlt source for a given row_limit.
SourceFn = Callable[[int | None], object]
# A pipeline's optional post-load validation: raises on failure (e.g. row-count mismatch).
ValidateFn = Callable[[dlt.Pipeline], None]


class PipelineSpec(BaseModel):
    """Declarative description of a runnable pipeline, consumed by `registry.run_pipeline`."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    name: str = Field(description="Short registry name; also the dataset prefix.")
    description: str = Field(description="One-line description for listings.")
    source: SourceFn = Field(description="Builds the dlt source for a given row_limit.")
    pipeline_name: str = Field(description="dlt pipeline name.")
    db_name: str = Field(description="Local DuckDB filename (ignored for BigQuery).")
    refresh: str | None = Field(default="drop_resources", description="dlt refresh mode for the run.")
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
    validate_fn: ValidateFn | None = Field(
        default=None, description="Optional post-load validation; raises on failure."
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
