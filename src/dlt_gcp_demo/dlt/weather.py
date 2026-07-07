"""Open-Meteo weather pipelines: `weather_forecast` and `weather_history`.

Open-Meteo returns parallel column arrays (a columnar time series) rather than list/detail
records, so instead of the `rest_api` config helper we use imperative dlt resources that zip the
arrays into flat per-timestamp rows. The flat scalar schema loads efficiently as parquet.

Two pipelines share the cities + transform but differ in freshness/load strategy:
- `weather_forecast` — the next 7 days, which change every run. Each run appends the forecast
  stamped with an `as_of` timestamp, accumulating a history of forecast snapshots (append).
- `weather_history` — the immutable past (archive/reanalysis API). Incrementally backfilled by
  date (cursor tracked in resource state), so re-runs only load new days plus a configurable
  `lookback_days` window re-merged for late-arriving corrections (merge on city+date).
"""

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta

import dlt
import requests

from dlt_gcp_demo.dlt.base import LoadWindow, PipelineSpec, parse_datetime, resolve_load_window

FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
FORECAST_DAYS = 7
ARCHIVE_LAG_DAYS = 5  # archive (reanalysis) data lags ~5 days behind real time
HISTORY_BACKFILL_DAYS = 30  # TODO: make the backfill window a parameter in a later phase

# (name, latitude, longitude) — a spread of cities across hemispheres/timezones.
CITIES = [
    ("Berlin", 52.52, 13.41),
    ("London", 51.51, -0.13),
    ("New York", 40.71, -74.01),
    ("Tokyo", 35.69, 139.69),
    ("Sydney", -33.87, 151.21),
    ("Nairobi", -1.29, 36.82),
    ("Sao Paulo", -23.55, -46.63),
    ("Los Angeles", 34.05, -118.24),
    ("San Diego", 32.72, -117.16),
    ("Stockholm", 59.33, 18.07),
]
HOURLY_VARIABLES = ["temperature_2m", "precipitation", "wind_speed_10m"]
DAILY_VARIABLES = ["temperature_2m_max", "temperature_2m_min", "precipitation_sum"]


def _fetch(url: str, lat: float, lon: float, **params: object) -> dict:
    resp = requests.get(
        url,
        params={"latitude": lat, "longitude": lon, "timezone": "UTC", **params},
        timeout=30,
    )
    resp.raise_for_status()
    return resp.json()


def _rows_from_block(city: str, lat: float, lon: float, block: dict, extra: dict | None = None) -> Iterator[dict]:
    """Zip a parallel-array block (dict of equal-length columns incl. 'time') into rows.

    `extra` adds constant columns to every row (e.g. an `as_of` snapshot timestamp).
    """
    extra = extra or {}
    times = block["time"]
    variables = [k for k in block if k != "time"]
    for i, time in enumerate(times):
        yield {
            "city": city,
            "latitude": lat,
            "longitude": lon,
            "time": time,
            **{var: block[var][i] for var in variables},
            **extra,
        }


# ── weather_forecast: rolling 7-day forecast, appended each run with an `as_of` snapshot ──


def _forecast_rows(granularity: str, variables: list[str], as_of: datetime, row_limit: int | None) -> Iterator[dict]:
    count = 0
    for city, lat, lon in CITIES:
        data = _fetch(FORECAST_URL, lat, lon, forecast_days=FORECAST_DAYS, **{granularity: ",".join(variables)})
        for row in _rows_from_block(city, lat, lon, data[granularity], {"as_of": as_of}):
            yield row
            count += 1
            if row_limit and count >= row_limit:
                return


@dlt.resource(name="weather_forecast_hourly", write_disposition="append")
def weather_forecast_hourly(as_of: datetime, row_limit: int | None = None) -> Iterator[dict]:
    yield from _forecast_rows("hourly", HOURLY_VARIABLES, as_of, row_limit)


@dlt.resource(name="weather_forecast_daily", write_disposition="append")
def weather_forecast_daily(as_of: datetime, row_limit: int | None = None) -> Iterator[dict]:
    yield from _forecast_rows("daily", DAILY_VARIABLES, as_of, row_limit)


@dlt.source
def weather_forecast_source(row_limit: int | None = None):
    as_of = datetime.now(UTC)  # one snapshot timestamp for the whole run
    yield weather_forecast_hourly(as_of, row_limit)
    yield weather_forecast_daily(as_of, row_limit)


weather_forecast_pipeline = PipelineSpec(
    name="weather_forecast",
    description="Open-Meteo 7-day forecast, appended each run with an 'as of' snapshot timestamp",
    source=lambda p: weather_forecast_source(row_limit=p.row_limit),  # forward-only: window ignored
    pipeline_name="weather_forecast",
    db_name="weather_forecast.duckdb",
    refresh=None,  # append snapshots — don't drop prior runs
)


# ── weather_history: incremental backfill from the archive API, by date ──


def _archive_window() -> tuple[datetime, datetime]:
    """Default backfill window (UTC datetimes): HISTORY_BACKFILL_DAYS ending ARCHIVE_LAG_DAYS ago."""
    end = datetime.now(UTC) - timedelta(days=ARCHIVE_LAG_DAYS)
    return end - timedelta(days=HISTORY_BACKFILL_DAYS), end


@dlt.resource(name="weather_history_daily", write_disposition="merge", primary_key=("city", "time"))
def weather_history_daily(
    row_limit: int | None = None, lookback_days: int = 0, window: LoadWindow | None = None
) -> Iterator[dict]:
    """Incrementally load daily archive data. `resolve_load_window` picks the [start, end] range: an
    explicit backfill `window`, else resume from the cursor minus a `lookback_days` re-merge window,
    else the full backfill.

    We track the cursor manually (rather than dlt.sources.incremental) so a `lookback_days` window
    is *re-fetched and re-merged* — dlt's incremental filter would instead drop rows <= last_value,
    defeating the lookback. `merge` on (city, time) makes the re-fetched overlap idempotent while
    still applying any late-arriving corrections.
    """
    default_start, default_end = _archive_window()
    last_loaded = dlt.current.resource_state().get("last_date")  # ISO date of newest date loaded
    start_dt, end_dt = resolve_load_window(
        cursor=parse_datetime(last_loaded) if last_loaded else None,
        lookback_days=lookback_days,
        default_start=default_start,
        default_end=default_end,
        window=window,
    )
    # date-grain: truncate. Clamp the end to archive availability — the reanalysis API has no data
    # for the most recent ~ARCHIVE_LAG_DAYS, so an explicit window.end past that would return empty.
    start, end = start_dt.date(), min(end_dt.date(), default_end.date())
    if start > end:
        # The whole requested window sits inside the archive lag zone (no data available yet).
        # Yield nothing and leave the cursor untouched rather than sending start > end to the API.
        return

    count = 0
    max_date = last_loaded
    for city, lat, lon in CITIES:
        data = _fetch(
            ARCHIVE_URL,
            lat,
            lon,
            start_date=start.isoformat(),
            end_date=end.isoformat(),
            daily=",".join(DAILY_VARIABLES),
        )
        for row in _rows_from_block(city, lat, lon, data["daily"]):
            yield row  # merge upserts on (city, time): idempotent + re-applies lookback corrections
            max_date = row["time"] if max_date is None else max(max_date, row["time"])
            count += 1
            if row_limit and count >= row_limit:
                dlt.current.resource_state()["last_date"] = max_date
                return
    dlt.current.resource_state()["last_date"] = max_date or end.isoformat()


@dlt.source
def weather_history_source(row_limit: int | None = None, lookback_days: int = 0, window: LoadWindow | None = None):
    yield weather_history_daily(row_limit=row_limit, lookback_days=lookback_days, window=window)


weather_history_pipeline = PipelineSpec(
    name="weather_history",
    description="Open-Meteo historical daily weather (archive), incrementally backfilled by date",
    # The lambda reads lookback_days off the spec (resolved at call time) so the spec is the single
    # knob — re-fetch the last N days each run to catch late-arriving/corrected archive data.
    source=lambda p: weather_history_source(
        row_limit=p.row_limit, lookback_days=weather_history_pipeline.lookback_days, window=p.window
    ),
    pipeline_name="weather_history",
    db_name="weather_history.duckdb",
    refresh=None,  # incremental: preserve the date cursor + existing rows across runs
    lookback_days=1,  # re-scan the last day each run for late archive corrections (0 = boundary only)
    grain="day",  # date-level cursor; backfillable via --start/--end
)
