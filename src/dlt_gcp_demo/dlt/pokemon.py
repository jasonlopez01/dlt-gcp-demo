"""PokeAPI pipeline: reference catalog via list/detail endpoints (full replace).

Each PokeAPI catalog exposes a paginated list endpoint whose entries carry a detail `url`; the
resource pages through the list and resolves every entry into its full detail payload. Detail
payloads keep their nested objects as JSON columns (`max_table_nesting=0`), which BigQuery can't
load from parquet, so the pipeline stages as jsonl.

Reference data: full replace each run, count-validated against the API's reported totals.
"""

from collections.abc import Iterator
from datetime import UTC, datetime

import dlt

from dlt_gcp_demo.config.logging_config import get_logger
from dlt_gcp_demo.dlt.base import PipelineSpec, write_audit_rows
from dlt_gcp_demo.dlt.http_client import request_json

logger = get_logger(__name__)

BASE_URL = "https://pokeapi.co/api/v2/"
PAGE_LIMIT = 1000

# Single source of truth for what to load: (list endpoint path, table name override).
# Drives both the resources and the post-load count validation below.
POKEAPI_RESOURCES = [
    ("pokemon", None),
    ("pokemon-species", None),
    ("generation", None),
    ("growth-rate", None),
    ("evolution-trigger", None),
    ("evolution-chain", None),
]
# Maps each list endpoint path -> destination table, for validating the API 'count'
# against loaded row counts. Derived from POKEAPI_RESOURCES so it can't drift.
VALIDATION_MAP = {path: (table_name or path.replace("-", "_")) for path, table_name in POKEAPI_RESOURCES}


def _list_ids(path: str) -> Iterator[str]:
    """Yield every record id from a paginated list endpoint.

    List entries carry a detail 'url' ending in the record id (e.g. '.../pokemon/1/'); we resolve
    by id uniformly since some resources expose only a 'url' and have no 'name'. Lazy: pages are
    only fetched as ids are consumed, so a row cap stops the pagination early too.
    """
    url: str | None = f"{BASE_URL}{path}"
    params: dict | None = {"limit": PAGE_LIMIT}
    while url:
        body = request_json("GET", url, params=params)
        for record in body["results"]:
            yield record["url"].rstrip("/").rsplit("/", 1)[-1]
        url = body.get("next")  # absolute URL carrying its own query params
        params = None


def _detail_rows(path: str) -> Iterator[dict]:
    """Resolve each list id into its full detail payload."""
    for record_id in _list_ids(path):
        yield request_json("GET", f"{BASE_URL}{path}/{record_id}")


@dlt.source()
def pokemon_source():
    for path, table_name in POKEAPI_RESOURCES:
        name = table_name or path.replace("-", "_")
        yield dlt.resource(
            _detail_rows(path),
            name=name,
            write_disposition="replace",
            max_table_nesting=0,  # keep nested payloads as JSON columns (loaded via jsonl staging)
            parallelized=True,  # extract the catalogs concurrently (pokemon + species dominate and
            # otherwise run back-to-back); concurrency is bounded by extract.workers so we don't
            # flood the rate-limited PokeAPI. Within a catalog the detail fetches stay sequential.
        )


def _fetch_api_count(list_path: str) -> int:
    """Return the total record count the API reports for a list endpoint.

    Uses limit=1 so we transfer a single row but still read the full 'count'.
    """
    return request_json("GET", f"{BASE_URL}{list_path}", params={"limit": 1}, timeout=30)["count"]


def validate_load_counts(pipeline: dlt.Pipeline, row_counts: dict[str, int]) -> None:
    """Validate destination row counts against the API's reported counts.

    For each (list_path -> table) pair in VALIDATION_MAP, compares the API 'count' to the
    number of rows actually persisted in the destination. Per-table results are appended to
    the `_load_validation` table, then a single aggregated error is raised if any table failed.

    Note: the API count is fetched separately from the load, so a mismatch could in
    theory reflect data changing mid-run; for PokeAPI the catalog is effectively static.
    """
    ran_at = datetime.now(UTC)
    results = []
    with pipeline.sql_client() as client:
        for list_path, table in VALIDATION_MAP.items():
            expected = _fetch_api_count(list_path)
            qualified = client.make_qualified_table_name(table)
            actual = client.execute_sql(f"SELECT count(*) FROM {qualified}")[0][0]
            ok = expected == actual
            log = logger.info if ok else logger.error
            log("count check %s: expected=%s actual=%s ok=%s", table, expected, actual, ok)
            results.append(
                {
                    "table_name": table,
                    "list_path": list_path,
                    "expected": expected,
                    "actual": actual,
                    "passed": ok,
                    "ran_at": ran_at,
                }
            )

    # Bookkeeping only — the pass/fail verdict below is what fails the run, so a write failure
    # (e.g. dlt schema drift) must not mask or fabricate a validation outcome.
    write_audit_rows(pipeline, results, "_load_validation")

    failed = [r for r in results if not r["passed"]]
    if failed:
        details = ", ".join(f"{r['table_name']} (expected {r['expected']}, got {r['actual']})" for r in failed)
        raise ValueError(f"Load count validation failed for: {details}")


# Declarative spec consumed by registry.run_pipeline (which owns the orchestration); this module
# just declares the source and the count-validation hook.
pokemon_pipeline = PipelineSpec(
    name="pokemon",
    description="PokeAPI reference data (pokemon, species, evolution, ...)",
    source=lambda p: pokemon_source(),  # reference: window ignored
    pipeline_name="rest_api_pokemon",  # unchanged from the rest_api-era module: keeps local state/db continuity
    db_name="rest_api_pokemon.duckdb",
    refresh="drop_resources",
    # jsonl for staged loads: resources keep nested objects (e.g. pokemon_species.color) as json
    # columns via max_table_nesting=0, which BigQuery can't load from parquet.
    loader_file_format="jsonl",
    validate_fn=validate_load_counts,
)
