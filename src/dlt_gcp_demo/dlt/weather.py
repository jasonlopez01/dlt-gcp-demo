"""Open-Meteo weather pipelines: `weather_forecast` and `weather_history`.

Open-Meteo returns parallel column arrays (a columnar time series) rather than list/detail
records, so the resources zip the arrays into flat per-timestamp rows. The flat scalar schema
loads efficiently as parquet.

Two pipelines share the cities + transform but differ in freshness/load strategy:
- `weather_forecast` — the next 7 days, which change every run. Each run appends the forecast
  stamped with an `as_of` timestamp, accumulating a history of forecast snapshots (append).
- `weather_history` — the immutable past (archive/reanalysis API). Incrementally backfilled by
  date via the shared `incremental_rows` loop (merge on city+date keeps re-fetched overlap
  idempotent while applying late-arriving corrections).
"""

from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta

import dlt

from dlt_gcp_demo.dlt.base import LoadWindow, PipelineSpec, incremental_rows
from dlt_gcp_demo.dlt.http_client import request_json

FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
FORECAST_DAYS = 7
ARCHIVE_LAG_DAYS = 5  # archive (reanalysis) data lags ~5 days behind real time
HISTORY_BACKFILL_DAYS = 30  # default first-run backfill window
LOOKBACK_DAYS = 1  # re-scan the last day each run for late archive corrections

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
    return request_json("GET", url, params={"latitude": lat, "longitude": lon, "timezone": "UTC", **params}, timeout=30)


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


def _forecast_rows(granularity: str, variables: list[str], as_of: datetime) -> Iterator[dict]:
    for city, lat, lon in CITIES:
        data = _fetch(FORECAST_URL, lat, lon, forecast_days=FORECAST_DAYS, **{granularity: ",".join(variables)})
        yield from _rows_from_block(city, lat, lon, data[granularity], {"as_of": as_of})


@dlt.resource(name="weather_forecast_hourly", write_disposition="append")
def weather_forecast_hourly(as_of: datetime) -> Iterator[dict]:
    yield from _forecast_rows("hourly", HOURLY_VARIABLES, as_of)


@dlt.resource(name="weather_forecast_daily", write_disposition="append")
def weather_forecast_daily(as_of: datetime) -> Iterator[dict]:
    yield from _forecast_rows("daily", DAILY_VARIABLES, as_of)


@dlt.source
def weather_forecast_source():
    as_of = datetime.now(UTC)  # one snapshot timestamp for the whole run
    yield weather_forecast_hourly(as_of)
    yield weather_forecast_daily(as_of)


weather_forecast_pipeline = PipelineSpec(
    name="weather_forecast",
    description="Open-Meteo 7-day forecast, appended each run with an 'as of' snapshot timestamp",
    source=lambda p: weather_forecast_source(),  # forward-only: window ignored
    pipeline_name="weather_forecast",
    db_name="weather_forecast.duckdb",
    refresh=None,  # append snapshots — don't drop prior runs
)


# ── weather_history: incremental backfill from the archive API, by date ──


def _archive_available_until() -> date:
    """Latest date the archive has data for (the reanalysis API lags ~ARCHIVE_LAG_DAYS)."""
    return (datetime.now(UTC) - timedelta(days=ARCHIVE_LAG_DAYS)).date()


def _fetch_archive(start_dt: datetime, end_dt: datetime) -> Iterator[dict]:
    """Fetch daily archive rows for [start, end], clamped to archive availability.

    A window that sits entirely inside the archive lag zone yields nothing (the shared loop then
    leaves the cursor untouched) rather than sending start > end to the API.
    """
    start = start_dt.date()
    end = min(end_dt.date(), _archive_available_until())
    if start > end:
        return
    for city, lat, lon in CITIES:
        data = _fetch(
            ARCHIVE_URL,
            lat,
            lon,
            start_date=start.isoformat(),
            end_date=end.isoformat(),
            daily=",".join(DAILY_VARIABLES),
        )
        yield from _rows_from_block(city, lat, lon, data["daily"])


@dlt.resource(name="weather_history_daily", write_disposition="merge", primary_key=("city", "time"))
def weather_history_daily(window: LoadWindow | None = None) -> Iterator[dict]:
    """Incrementally load daily archive data through the shared `incremental_rows` loop.

    `merge` on (city, time) makes the re-fetched lookback overlap idempotent while still applying
    any late-arriving corrections.
    """
    end = datetime.combine(_archive_available_until(), datetime.min.time(), tzinfo=UTC)
    yield from incremental_rows(
        _fetch_archive,
        cursor_from_row=lambda r: r["time"],
        default_start=end - timedelta(days=HISTORY_BACKFILL_DAYS),
        default_end=end,
        lookback_days=LOOKBACK_DAYS,
        window=window,
        state_key="last_date",
    )


@dlt.source
def weather_history_source(window: LoadWindow | None = None):
    yield weather_history_daily(window=window)


weather_history_pipeline = PipelineSpec(
    name="weather_history",
    description="Open-Meteo historical daily weather (archive), incrementally backfilled by date",
    source=lambda p: weather_history_source(window=p.window),
    pipeline_name="weather_history",
    db_name="weather_history.duckdb",
    refresh=None,  # incremental: preserve the date cursor + existing rows across runs
    incremental=True,  # date cursor; backfillable via --start/--end
)
