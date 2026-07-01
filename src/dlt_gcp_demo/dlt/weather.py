"""Open-Meteo weather pipelines: `weather_forecast` and `weather_history`.

Open-Meteo returns parallel column arrays (a columnar time series) rather than list/detail
records, so instead of the `rest_api` config helper we use imperative dlt resources that zip the
arrays into flat per-timestamp rows. The flat scalar schema loads efficiently as parquet.

Two pipelines share the cities + transform but differ in freshness/load strategy:
- `weather_forecast` — the next 7 days, which change every run. Each run appends the forecast
  stamped with an `as_of` timestamp, accumulating a history of forecast snapshots (append).
- `weather_history` — the immutable past (archive/reanalysis API). Incrementally backfilled by
  date with a dlt cursor, so re-runs only load newly available days (merge on city+date).
"""

from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta

import dlt
import requests

from dlt_gcp_demo.dlt.base import PipelineSpec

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
    source=lambda row_limit=None: weather_forecast_source(row_limit=row_limit),
    pipeline_name="weather_forecast",
    db_name="weather_forecast.duckdb",
    refresh=None,  # append snapshots — don't drop prior runs
)


# ── weather_history: incremental backfill from the archive API, by date ──


def _archive_window() -> tuple[date, date]:
    """The backfill window: HISTORY_BACKFILL_DAYS ending ARCHIVE_LAG_DAYS before today."""
    end = date.today() - timedelta(days=ARCHIVE_LAG_DAYS)
    return end - timedelta(days=HISTORY_BACKFILL_DAYS), end


@dlt.resource(name="weather_history_daily", write_disposition="merge", primary_key=("city", "time"))
def weather_history_daily(
    row_limit: int | None = None,
    cursor: dlt.sources.incremental[str] = dlt.sources.incremental("time"),
) -> Iterator[dict]:
    # Resume from the last loaded date (dlt tracks it in state); backfill window start on first run.
    backfill_start, end = _archive_window()
    start = cursor.last_value or backfill_start.isoformat()
    count = 0
    for city, lat, lon in CITIES:
        data = _fetch(
            ARCHIVE_URL, lat, lon, start_date=start, end_date=end.isoformat(), daily=",".join(DAILY_VARIABLES)
        )
        for row in _rows_from_block(city, lat, lon, data["daily"]):
            yield row  # dlt's incremental cursor filters out dates already loaded
            count += 1
            if row_limit and count >= row_limit:
                return


@dlt.source
def weather_history_source(row_limit: int | None = None):
    yield weather_history_daily(row_limit=row_limit)


weather_history_pipeline = PipelineSpec(
    name="weather_history",
    description="Open-Meteo historical daily weather (archive), incrementally backfilled by date",
    source=lambda row_limit=None: weather_history_source(row_limit=row_limit),
    pipeline_name="weather_history",
    db_name="weather_history.duckdb",
    refresh=None,  # incremental: preserve the date cursor + existing rows across runs
)
