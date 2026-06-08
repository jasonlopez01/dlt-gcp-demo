# dlt Pipeline Metadata & Stats

## What dlt Persists Automatically

dlt writes load metadata to the destination in the `data` dataset (the `dataset_name` set on the pipeline). These tables exist in both DuckDB and BigQuery:

| Table | Contents |
|---|---|
| `_dlt_loads` | One row per load run: load ID, status, schema name, timestamp, schema version hash |
| `_dlt_pipeline_state` | Pipeline state snapshots including incremental cursors |
| `_dlt_version` | Schema version history |

Query example:
```sql
SELECT * FROM data._dlt_loads ORDER BY inserted_at DESC;
```

## What dlt Does NOT Persist Natively

- Row counts per table
- Runtime / duration
- Detailed per-resource stats

This info lives in the `load_info` object returned by `pipeline.run()` but is not automatically written anywhere.

## Options for Persisting Run Stats

`load_info` contains rows loaded, load packages, job statuses, timing, etc. To persist it:

1. **Structured logging** — call `load_info.asdict()` and log it as JSON. On GCP this lands in Cloud Logging and is queryable.
2. **Manual write** — parse `load_info.asdict()` and insert into a stats table or file.
3. **Another dlt pipeline** — use dlt to load `load_info` data into its own table.
4. **dlt[hub]** — their hosted platform tracks this automatically.

### Recommended for GCP Deployments

Use structured logging on `load_info.asdict()` so run stats flow into Cloud Logging automatically:

```python
import json
import logging

load_info = pipeline.run(pokemon_source())
logging.info("pipeline_load_info", extra={"json_fields": load_info.asdict()})
```
