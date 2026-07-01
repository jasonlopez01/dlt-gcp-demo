"""PokeAPI dlt pipeline: declares the `pokemon` PipelineSpec (source + count validation)."""

from datetime import datetime, timezone

import dlt
import requests
from dlt.sources.rest_api import RESTAPIConfig, rest_api_resources

from dlt_gcp_demo.config.logging_config import get_logger
from dlt_gcp_demo.dlt.base import PipelineSpec

logger = get_logger(__name__)

BASE_URL = "https://pokeapi.co/api/v2/"
# Below defaults are applied to all resources (API endpoints)
RESOURCE_DEFAULTS: RESTAPIConfig["resource_defaults"] = {  # noqa: F821 (dlt TypedDict subscript)
    "write_disposition": "replace",
}
# List endpoints return a paginated envelope: {count, next, previous, results: [{name, url}]}
# so we declare the paginator explicitly and select the 'results' array.
# (Detail endpoints take only a path id, so they get no pagination params.)
LIST_ENDPOINT_DEFAULTS = {
    "data_selector": "results",
    "paginator": {
        "type": "json_link",
        "next_url_path": "next",
    },
    "params": {
        "limit": 1000,
    },
}
# Each API resource exposes a list endpoint (returning a 'url' per record) plus a detail
# endpoint. For each we use two dlt resources: an unmaterialized list resource
# (selected=False) that supplies record ids, and a detail resource that resolves each id
# into its full payload. NOTE: the detail resource 'name' becomes the table name.


def _id_from_url(record: dict) -> dict:
    """Add an 'id' parsed from a list entry's detail 'url' (e.g. '.../pokemon/1/').

    Every PokeAPI list summary exposes a 'url' ending in the record id, and every detail
    endpoint accepts that id, so we resolve all resources by id uniformly (some resources
    expose only a 'url' and have no 'name' to resolve on anyway).
    """
    record["id"] = record["url"].rstrip("/").rsplit("/", 1)[-1]
    return record


def list_detail_resources(
    path: str, *, table_name: str | None = None, row_limit: int | None = None
) -> list[dict]:
    """Build the (list, detail) resource pair for a PokeAPI list/detail endpoint.

    path: hyphenated API path segment, e.g. 'pokemon-species'.
    table_name: destination table for the detail records (defaults to path, '-' -> '_').
    row_limit: if set, cap the resource to this many records by fetching a single page of
        that size instead of paginating the full catalog (for fast dev runs).

    The list resource is unmaterialized and only supplies ids (parsed from each entry's
    'url') that the detail resource resolves into full payloads.
    """
    table_name = table_name or path.replace("-", "_")
    list_name = f"{table_name}_list"
    ref = f"{table_name}_ref"
    list_endpoint = (
        {"path": path, **LIST_ENDPOINT_DEFAULTS, "params": {"limit": row_limit}, "paginator": "single_page"}
        if row_limit
        else {"path": path, **LIST_ENDPOINT_DEFAULTS}
    )
    return [
        {
            "name": list_name,
            "selected": False,  # just an index of urls; don't materialize a table
            "endpoint": list_endpoint,
            "processing_steps": [{"map": _id_from_url}],
        },
        {
            "name": table_name,
            "max_table_nesting": 0,
            "endpoint": {
                "path": f"{path}/{{{ref}}}",
                "params": {
                    ref: {"type": "resolve", "resource": list_name, "field": "id"},
                },
            },
        },
    ]


# Single source of truth for what to load: (list endpoint path, table name override).
# Drives both the dlt resources and the post-load count validation below.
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
VALIDATION_MAP = {
    path: (table_name or path.replace("-", "_")) for path, table_name in POKEAPI_RESOURCES
}


def _build_resources(row_limit: int | None = None) -> list[dict]:
    """Build all (list, detail) resource pairs from POKEAPI_RESOURCES."""
    return [
        resource
        for path, table_name in POKEAPI_RESOURCES
        for resource in list_detail_resources(path, table_name=table_name, row_limit=row_limit)
    ]


@dlt.source()
def pokemon_source(row_limit: int | None = None):
    config: RESTAPIConfig = {
        "client": {"base_url": BASE_URL},
        "resource_defaults": RESOURCE_DEFAULTS,
        "resources": _build_resources(row_limit),
    }
    yield from rest_api_resources(config)


def _fetch_api_count(list_path: str) -> int:
    """Return the total record count the API reports for a list endpoint.

    Uses limit=1 so we transfer a single row but still read the full 'count'.
    """
    resp = requests.get(f"{BASE_URL}{list_path}", params={"limit": 1}, timeout=30)
    resp.raise_for_status()
    return resp.json()["count"]


def validate_load_counts(pipeline: dlt.Pipeline) -> None:
    """Validate destination row counts against the API's reported counts.

    For each (list_path -> table) pair in VALIDATION_MAP, compares the API 'count' to the
    number of rows actually persisted in the destination. Per-table results are appended to
    the `_load_validation` table, then a single aggregated error is raised if any table failed.

    Note: the API count is fetched separately from the load, so a mismatch could in
    theory reflect data changing mid-run; for PokeAPI the catalog is effectively static.
    """
    ran_at = datetime.now(timezone.utc)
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

    pipeline.run(
        dlt.resource(results, name="_load_validation", max_table_nesting=0),
        refresh=None,
        write_disposition="append",
    )

    failed = [r for r in results if not r["passed"]]
    if failed:
        details = ", ".join(
            f"{r['table_name']} (expected {r['expected']}, got {r['actual']})" for r in failed
        )
        raise ValueError(f"Load count validation failed for: {details}")


# Declarative spec consumed by registry.run_pipeline (which owns the orchestration); this module
# just declares the source, config, and the count-validation hook.
pokemon_pipeline = PipelineSpec(
    name="pokemon",
    description="PokeAPI reference data (pokemon, species, evolution, ...)",
    source=lambda row_limit=None: pokemon_source(row_limit=row_limit),
    pipeline_name="rest_api_pokemon",
    db_name="rest_api_pokemon.duckdb",
    refresh="drop_resources",
    # jsonl for staged loads: resources keep nested objects (e.g. pokemon_species.color) as json
    # columns via max_table_nesting=0, which BigQuery can't load from parquet.
    loader_file_format="jsonl",
    validate_fn=validate_load_counts,
)
