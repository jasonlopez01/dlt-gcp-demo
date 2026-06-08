import dlt
from dlt.sources.rest_api import RESTAPIConfig, rest_api_resources

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.config.logging_config import get_logger

logger = get_logger(__name__)

BASE_URL = "https://pokeapi.co/api/v2/"
# Below defaults are applied to all resources (API endpoints)
RESOURCE_DEFAULTS: RESTAPIConfig["resource_defaults"] = {
    "write_disposition": "replace",
    "endpoint": {
        "params": {
            "limit": 1000,
        },
    },
}
# API's root resources return list of IDs/URLs with details
# so we need to use a secondary resource to resolve the details (nested resource)
# and then set 'selected' to False on the parent resource to skip creating a table for it
# NOTE: 'name' becomes table name and dlt reference
RESOURCES: RESTAPIConfig["resources"] = [
    {
        "name": "pokemon_list",
        "selected": False,
        "endpoint": {
            "path": "pokemon",
        },
    },
    {
        "name": "pokemon",
        "max_table_nesting": 0,
        "endpoint": {
            "path": "pokemon/{pokemon_name}",
            "params": {
                "pokemon_name": {
                    "type": "resolve",
                    "resource": "pokemon_list",
                    "field": "name",
                }
            },
        },
    },
    {
        "name": "berry_list",
        "selected": False,
        "endpoint": {
            "path": "berry",
        },
    },
    {
        "name": "berries",
        "max_table_nesting": 0,
        "endpoint": {
            "path": "berry/{berry_name}",
            "params": {
                "berry_name": {
                    "type": "resolve",
                    "resource": "berry_list",
                    "field": "name",
                }
            },
        },
    }
]


@dlt.source()
def pokemon_source():
    config: RESTAPIConfig = {
            "client": {
                "base_url": BASE_URL
            },
            "resource_defaults": RESOURCE_DEFAULTS,
            "resources": RESOURCES,
        }
    yield from rest_api_resources(config)


def load_pokemon() -> None:
    pipeline = dlt.pipeline(
        pipeline_name="rest_api_pokemon",
        destination=dlt.destinations.duckdb(f"{APP_CONFIG.LOCAL_PIPELINES_DIR}/rest_api_pokemon.duckdb"),
        dataset_name="data",
        pipelines_dir=APP_CONFIG.LOCAL_PIPELINES_DIR,
        dev_mode=False, # If true each pipeline run creates new timestamp sufixed tables
        refresh="drop_sources", # deletes everything on every run (fetched data, pipline state, etc.)
        progress="log", # logs progress to the console
    )

    load_info = pipeline.run(pokemon_source())
    print(load_info)
    # Below looks pretty ugly locally...
    #logger.info("pipeline_load_info", extra={"json_fields": load_info.asdict()})


if __name__ == "__main__":
    load_pokemon()
