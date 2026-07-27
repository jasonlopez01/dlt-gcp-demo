#!/usr/bin/env python3
"""One staged-load run for the parquet-vs-jsonl comparison. See parquet_vs_jsonl_DESIGN.md.

Generates N synthetic flat rows and loads them into BigQuery via GCS staging in the given format,
timing the run and recording the metrics that decide whether the loader_file_format knob earns its
keep (speed, BQ load-step time, staging bytes; peak RSS is captured by the outer /usr/bin/time).

Run ONE config per process (so the outer driver can measure peak RSS cleanly):
    APP_CONFIG_FILE=stage.env uv run python scripts/benchmark/parquet_vs_jsonl.py \
        --format parquet --rows 100000 --run 1

Requires APP_CONFIG_FILE=stage.env (BigQuery destination + GCS staging via SA impersonation).
"""

import argparse
import datetime as dt
import json
import pathlib
import random
import time

import dlt

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.dlt.base import resolve_destination, resolve_staging

RESULTS_DIR = pathlib.Path(__file__).resolve().parents[2] / "secrets" / "benchmark" / "pq_jsonl_results"
CATEGORIES = ["alpha", "beta", "gamma", "delta", "epsilon"]


def synthetic_rows(n: int, seed: int):
    """Yield n flat rows of a representative mixed-type shape (ints/floats/timestamp/strings/bool).

    Streaming generator (O(1) memory) so the generator itself never dominates — what we measure is
    dlt's normalize+load buffering, not row construction. Fixed seed => parquet and jsonl at a given
    volume load byte-identical data.
    """
    rng = random.Random(seed)
    base_ts = dt.datetime(2024, 1, 1, tzinfo=dt.UTC)
    for i in range(n):
        yield {
            "id": i,
            "user_id": rng.randint(1, 1_000_000),
            "amount": round(rng.uniform(0, 10_000), 2),
            "score": rng.random(),
            "ts": (base_ts + dt.timedelta(seconds=i)).isoformat(),
            "category": rng.choice(CATEGORIES),
            "code": f"{rng.randint(0, 9999):04d}",
            "active": rng.random() > 0.5,
        }


def nested_rows(n: int, seed: int):
    """Yield n rows with nested json fields — the pokemon-style shape the loader_file_format knob
    exists for. Kept as json columns via max_table_nesting=0 by the caller.

    Two single-level nested objects (`address`, `metrics`) plus one two-level (`profile.contact`),
    per the requested shape. jsonl loads these as native BigQuery JSON; parquet can't load a
    json-typed column into BigQuery — this test shows what parquet actually does with them.
    """
    rng = random.Random(seed)
    base_ts = dt.datetime(2024, 1, 1, tzinfo=dt.UTC)
    for i in range(n):
        yield {
            "id": i,
            "ts": (base_ts + dt.timedelta(seconds=i)).isoformat(),
            "amount": round(rng.uniform(0, 10_000), 2),
            "address": {"city": rng.choice(CATEGORIES), "zip": f"{rng.randint(0, 99999):05d}"},  # nested obj
            "metrics": {"clicks": rng.randint(0, 500), "views": rng.randint(0, 5000)},  # nested obj
            "profile": {  # two levels of nesting
                "tier": rng.choice(["free", "pro", "enterprise"]),
                "contact": {"email": f"user{i}@example.com", "phone": f"555{rng.randint(0, 9999):04d}"},
            },
        }


WIDE_COLS = 200


def wide_rows(n: int, seed: int):
    """Yield n WIDE, numeric-heavy rows (~200 int/float columns) — parquet's best case.

    Wide + typed + full-column-load is where columnar formats should win (parquet/avro splittable
    parallel load, no text parsing, and JSON pays a field-name-per-value tax on every number).
    Tests whether parquet pulls ahead here, confirming that the narrow 8-col shape (not parquet
    itself) drove the earlier jsonl win.
    """
    rng = random.Random(seed)
    for i in range(n):
        row = {"id": i}
        for c in range(WIDE_COLS):
            if c % 2 == 0:
                row[f"n{c:03d}"] = rng.randint(0, 1_000_000)  # int column
            else:
                row[f"f{c:03d}"] = round(rng.uniform(0, 1_000_000), 4)  # float column
        yield row


def _staging_bytes(dataset: str, table: str) -> int | None:
    """Total bytes of the staged files dlt wrote for this table (parquet vs jsonl.gz sizes)."""
    import subprocess

    bucket = APP_CONFIG.BIGQUERY_STAGING_BUCKET
    if not bucket:
        return None
    path = f"{bucket.rstrip('/')}/{dataset}/{table}/"
    p = subprocess.run(
        ["gcloud", "storage", "du", "-s", path, "--project", APP_CONFIG.BIGQUERY_PROJECT],
        capture_output=True,
        text=True,
        timeout=120,
    )
    if p.returncode != 0 or not p.stdout.strip():
        return None
    try:
        return int(p.stdout.split()[0])
    except (IndexError, ValueError):
        return None


def _load_step_seconds(pipeline: dlt.Pipeline) -> float | None:
    """dlt's load-step wall time from the trace (the BigQuery load portion)."""
    try:
        for step in pipeline.last_trace.steps:
            if step.step == "load":
                return round(step.finished_at.timestamp() - step.started_at.timestamp(), 2)
    except Exception:
        pass
    return None


def _column_types(dataset: str, table: str) -> dict | None:
    """BigQuery column name -> data type for the loaded table (shows JSON vs STRING for nested fields)."""
    import subprocess

    sql = (
        f"select column_name, data_type from `{APP_CONFIG.BIGQUERY_PROJECT}`.{dataset}."
        f"INFORMATION_SCHEMA.COLUMNS where table_name='{table}' order by ordinal_position"
    )
    p = subprocess.run(
        ["bq", "query", f"--project_id={APP_CONFIG.BIGQUERY_PROJECT}", "--use_legacy_sql=false", "--format=json", sql],
        capture_output=True,
        text=True,
        timeout=120,
    )
    if p.returncode != 0 or not p.stdout.strip():
        return None
    try:
        return {r["column_name"]: r["data_type"] for r in json.loads(p.stdout)}
    except (json.JSONDecodeError, KeyError):
        return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--format", required=True, choices=["parquet", "jsonl"])
    ap.add_argument("--rows", type=int, required=True)
    ap.add_argument("--run", type=int, default=1)
    ap.add_argument(
        "--shape",
        choices=["flat", "nested", "wide"],
        default="flat",
        help="flat=8 mixed cols; nested=json columns (max_table_nesting=0); wide=~200 numeric cols.",
    )
    args = ap.parse_args()
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)

    if APP_CONFIG.PIPELINE_DESTINATION != "bigquery":
        raise SystemExit("Run with APP_CONFIG_FILE=stage.env (needs the BigQuery destination + GCS staging).")

    # Distinct dataset+table per (shape, format, volume) so runs don't interfere and bytes are clean.
    shape = args.shape
    tag = f"{shape}_{args.format}_{args.rows}"
    dataset = f"bench_pqjsonl_{tag}"
    table = shape
    if APP_CONFIG.PIPELINE_BUFFER_MAX_ITEMS:
        dlt.config["data_writer.buffer_max_items"] = APP_CONFIG.PIPELINE_BUFFER_MAX_ITEMS

    # Reuse the project's destination + staging resolution so dest and staging share the same
    # (impersonated, locally) credentials — matching production exactly. db_name is ignored for BigQuery.
    pipeline = dlt.pipeline(
        pipeline_name=f"bench_pqjsonl_{tag}",
        destination=resolve_destination("bench_pqjsonl.duckdb"),
        staging=resolve_staging(),
        dataset_name=dataset,
        pipelines_dir=APP_CONFIG.LOCAL_PIPELINES_DIR,
        progress="log",
    )
    if shape == "nested":
        # max_table_nesting=0 keeps nested objects as json columns (the pokemon-style path the knob
        # exists for) rather than normalizing them into child tables.
        resource = dlt.resource(
            nested_rows(args.rows, seed=args.rows), name=table, write_disposition="replace", max_table_nesting=0
        )
    else:
        gen = wide_rows if shape == "wide" else synthetic_rows
        resource = dlt.resource(gen(args.rows, seed=args.rows), name=table, write_disposition="replace")

    error = None
    duration = None
    started = time.perf_counter()
    try:
        load_info = pipeline.run(resource, loader_file_format=args.format)
        duration = round(time.perf_counter() - started, 2)
        load_info.raise_on_failed_jobs()
    except Exception as exc:  # a format that can't handle this data (e.g. parquet + json columns) is a RESULT
        duration = round(time.perf_counter() - started, 2)
        error = f"{type(exc).__name__}: {str(exc)[:300]}"

    row_counts = {}
    try:
        row_counts = dict(pipeline.last_trace.last_normalize_info.row_counts)
    except Exception:
        pass
    record = {
        "shape": shape,
        "format": args.format,
        "rows_requested": args.rows,
        "rows_loaded": row_counts.get(table),
        "run": args.run,
        "status": "error" if error else "ok",
        "error": error,
        "duration_sec": duration,
        "load_step_sec": _load_step_seconds(pipeline),
        "staging_bytes": _staging_bytes(dataset, table),
        "column_types": _column_types(dataset, table) if not error else None,
        "dataset": dataset,
        "captured_at": dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    out = RESULTS_DIR / f"{tag}__run{args.run}.json"
    out.write_text(json.dumps(record, indent=2))
    print(
        f"DONE {shape}/{args.format} rows={args.rows} run={args.run}: status={record['status']} "
        f"dur={duration}s load={record['load_step_sec']}s bytes={record['staging_bytes']} loaded={record['rows_loaded']}"
    )
    if error:
        print(f"  ERROR: {error}")
    if record["column_types"]:
        nested_cols = {k: v for k, v in record["column_types"].items() if k in ("address", "metrics", "profile")}
        if nested_cols:
            print(f"  nested column types: {nested_cols}")


if __name__ == "__main__":
    main()
