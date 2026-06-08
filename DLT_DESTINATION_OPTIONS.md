# dlt Destination Switching Options

Options for parameterizing the dlt destination to switch between DuckDB (local) and BigQuery (cloud).

---

## Option 1: TOML Config per Environment (dlt-native)

Define named destinations in `.dlt/config.toml` per environment, then reference by name in code. Pipeline code stays the same regardless of destination.

```python
pipeline = dlt.pipeline(
    pipeline_name="rest_api_pokemon",
    destination="my_pokemon_dest",  # name resolved from config
)
```

```toml
# .dlt/config.toml (local)
[destination.my_pokemon_dest]
destination_type = "duckdb"
credentials = "./local_pipelines/rest_api_pokemon.duckdb"
```

```toml
# .dlt/config.toml (prod)
[destination.my_pokemon_dest]
destination_type = "bigquery"
location = "US"
```

**Pros:** No code changes to switch environments, dlt-native pattern.  
**Cons:** Doesn't integrate cleanly with the existing `APP_CONFIG` pattern; requires managing separate `.dlt/` configs per environment.

---

## Option 2: Programmatic Destination Parameter

Similar to how `github_pipeline.py` parameterizes the source, parameterize the destination. Callers decide which destination to use.

```python
def load_pokemon(destination=None) -> None:
    if destination is None:
        destination = dlt.destinations.duckdb(
            f"{APP_CONFIG.LOCAL_PIPELINES_DIR}/rest_api_pokemon.duckdb"
        )
    pipeline = dlt.pipeline(
        pipeline_name="rest_api_pokemon",
        destination=destination,
        dataset_name="data",
        pipelines_dir=APP_CONFIG.LOCAL_PIPELINES_DIR,
        refresh="drop_sources",
        progress="log",
    )
    load_info = pipeline.run(pokemon_source())
    print(load_info)
```

Callers switch it at runtime:

```python
# local
load_pokemon()

# bigquery
load_pokemon(destination=dlt.destinations.bigquery())
```

**Pros:** Fits existing patterns, flexible, easy to test.  
**Cons:** Callers need to know which destination to pass; doesn't tie into config files automatically.

---

## Option 3: `APP_CONFIG`-driven Destination (Recommended)

Add a `PIPELINE_DESTINATION` field to `AppConfigModel` and resolve the destination inside the pipeline. Ties destination switching into the existing `local.env` / `prod.env` pattern.

```python
# app_config.py
PIPELINE_DESTINATION: str = Field(default="duckdb", description="dlt destination type (duckdb, bigquery)")
```

```python
# rest_api_pokemon.py
def _get_destination():
    if APP_CONFIG.PIPELINE_DESTINATION == "bigquery":
        return dlt.destinations.bigquery()
    return dlt.destinations.duckdb(
        f"{APP_CONFIG.LOCAL_PIPELINES_DIR}/rest_api_pokemon.duckdb"
    )

def load_pokemon() -> None:
    pipeline = dlt.pipeline(
        pipeline_name="rest_api_pokemon",
        destination=_get_destination(),
        ...
    )
```

```bash
# local.env
PIPELINE_DESTINATION=duckdb

# prod.env
PIPELINE_DESTINATION=bigquery
```

**Pros:** Integrates with existing `APP_CONFIG` pattern, environment-driven with no code changes, explicit and visible in config files.  
**Cons:** Slightly more boilerplate in `app_config.py`.

---

## BigQuery Credentials

Regardless of approach, BigQuery requires credentials. dlt supports:

1. **Service account JSON** — set in `.dlt/secrets.toml`:
   ```toml
   [destination.bigquery.credentials]
   project_id = "my-project"
   private_key = "-----BEGIN RSA PRIVATE KEY-----..."
   client_email = "my-service-account@my-project.iam.gserviceaccount.com"
   ```

2. **`GOOGLE_APPLICATION_CREDENTIALS` env var** — dlt falls back to this automatically, which works well with GCP infrastructure (Cloud Run, etc.) using Workload Identity or a mounted service account key.
