"""Marketstack pipelines: `stocks` and `tickers`.

- `stocks` — end-of-day prices + splits + dividends for a set of symbols. All three are
  time series keyed by date and get adjusted/revised after publication, so they're incremental
  (state cursor + `merge`) and use `PipelineSpec.lookback_days` to re-apply late corrections.
- `tickers` — ticker reference metadata for the same symbols (a small catalog / join table);
  reference data, so it's a full replace.

The Marketstack API key is resolved from GCP Secret Manager at run time (config holds the secret
*id*, not the key). Flat scalar schemas -> parquet.
"""

from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta

import dlt
import requests
from dlt.common.exceptions import TerminalValueError

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.dlt.base import LoadWindow, PipelineSpec, parse_datetime, resolve_load_window
from dlt_gcp_demo.utils.gcp_secrets import get_secret

BASE_URL = "https://api.marketstack.com/v1"
SYMBOLS = ["AAPL", "MSFT", "GOOGL", "AMZN", "NVDA", "TSLA"]
PAGE_LIMIT = 1000  # marketstack max page size

# Backfill windows (days). EOD is daily; splits/dividends are sparse events, so we look back
# further to actually capture some history (they're small, so it stays cheap).
EOD_BACKFILL_DAYS = 30
SPLITS_BACKFILL_DAYS = 365 * 5
DIVIDENDS_BACKFILL_DAYS = 365 * 2

EOD_FIELDS = ["open", "high", "low", "close", "volume", "adj_close", "exchange"]


def _access_key() -> str:
    secret_id = APP_CONFIG.MARKETSTACK_API_KEY_SECRET
    if not secret_id:
        # terminal: config error, not retryable (see registry._is_retryable)
        raise TerminalValueError("MARKETSTACK_API_KEY_SECRET is not set — configure the Secret Manager secret id.")
    return get_secret(secret_id)


def _fetch_paginated(path: str, **params: object) -> Iterator[dict]:
    """Yield every record from a marketstack list endpoint, following pagination."""
    offset = 0
    while True:
        resp = requests.get(
            f"{BASE_URL}/{path}",
            params={"access_key": _access_key(), "limit": PAGE_LIMIT, "offset": offset, **params},
            timeout=30,
        )
        resp.raise_for_status()
        body = resp.json()
        data = body.get("data", [])
        yield from data
        pagination = body.get("pagination", {})
        offset += pagination.get("count", 0)
        if not data or offset >= pagination.get("total", 0):
            return


# ── stocks: EOD prices + splits + dividends (incremental by date) ──


def _incremental_by_date(
    path: str,
    backfill_days: int,
    clean: Callable[[dict], dict],
    row_limit: int | None,
    lookback_days: int,
    window: LoadWindow | None,
) -> Iterator[dict]:
    """Shared incremental-by-date load. `resolve_load_window` picks the [start, end] range: an
    explicit backfill `window`, else resume from the cursor minus a `lookback_days` re-merge window,
    else the full backfill. Records are cleaned to flat rows with a `date` (trading day) cursor/key.
    """
    default_end = datetime.now(UTC)
    default_start = default_end - timedelta(days=backfill_days)
    last_loaded = dlt.current.resource_state().get("last_date")
    start_dt, end_dt = resolve_load_window(
        cursor=parse_datetime(last_loaded) if last_loaded else None,
        lookback_days=lookback_days,
        default_start=default_start,
        default_end=default_end,
        window=window,
    )
    start, end = start_dt.date(), end_dt.date()  # date-grain: truncate to trading days

    count = 0
    max_date = last_loaded
    for record in _fetch_paginated(
        path, symbols=",".join(SYMBOLS), date_from=start.isoformat(), date_to=end.isoformat(), sort="ASC"
    ):
        row = clean(record)
        yield row  # merge upserts on (symbol, date): idempotent + re-applies revisions
        max_date = row["date"] if max_date is None else max(max_date, row["date"])
        count += 1
        if row_limit and count >= row_limit:
            dlt.current.resource_state()["last_date"] = max_date
            return
    dlt.current.resource_state()["last_date"] = max_date or end.isoformat()


def _clean_eod(r: dict) -> dict:
    return {"symbol": r["symbol"], "date": r["date"][:10], **{f: r.get(f) for f in EOD_FIELDS}}


def _clean_split(r: dict) -> dict:
    return {"symbol": r["symbol"], "date": r["date"][:10], "split_factor": r.get("split_factor")}


def _clean_dividend(r: dict) -> dict:
    return {"symbol": r["symbol"], "date": r["date"][:10], "dividend": r.get("dividend")}


@dlt.resource(name="stock_eod", write_disposition="merge", primary_key=("symbol", "date"))
def stock_eod(row_limit: int | None = None, lookback_days: int = 0, window: LoadWindow | None = None) -> Iterator[dict]:
    yield from _incremental_by_date("eod", EOD_BACKFILL_DAYS, _clean_eod, row_limit, lookback_days, window)


@dlt.resource(name="stock_splits", write_disposition="merge", primary_key=("symbol", "date"))
def stock_splits(
    row_limit: int | None = None, lookback_days: int = 0, window: LoadWindow | None = None
) -> Iterator[dict]:
    yield from _incremental_by_date("splits", SPLITS_BACKFILL_DAYS, _clean_split, row_limit, lookback_days, window)


@dlt.resource(name="stock_dividends", write_disposition="merge", primary_key=("symbol", "date"))
def stock_dividends(
    row_limit: int | None = None, lookback_days: int = 0, window: LoadWindow | None = None
) -> Iterator[dict]:
    yield from _incremental_by_date(
        "dividends", DIVIDENDS_BACKFILL_DAYS, _clean_dividend, row_limit, lookback_days, window
    )


@dlt.source
def stocks_source(row_limit: int | None = None, lookback_days: int = 0, window: LoadWindow | None = None):
    yield stock_eod(row_limit=row_limit, lookback_days=lookback_days, window=window)
    yield stock_splits(row_limit=row_limit, lookback_days=lookback_days, window=window)
    yield stock_dividends(row_limit=row_limit, lookback_days=lookback_days, window=window)


stocks_pipeline = PipelineSpec(
    name="stocks",
    description="Marketstack EOD prices, splits & dividends (AAPL, MSFT, GOOGL, AMZN, NVDA, TSLA)",
    source=lambda p: stocks_source(
        row_limit=p.row_limit, lookback_days=stocks_pipeline.lookback_days, window=p.window
    ),
    pipeline_name="marketstack",
    db_name="marketstack.duckdb",
    refresh=None,  # incremental: preserve the date cursor + existing rows across runs
    lookback_days=3,  # stocks get revised (splits/dividends/corrections) — re-scan the last few days
    grain="day",  # date-level cursor; backfillable via --start/--end
)


# ── tickers: reference metadata for the tracked symbols (full replace) ──


def _clean_ticker(record: dict) -> dict:
    exchange = record.get("stock_exchange") or {}
    return {
        "symbol": record.get("symbol"),
        "name": record.get("name"),
        "exchange_mic": exchange.get("mic"),
        "exchange_name": exchange.get("name"),
        "country": exchange.get("country_code"),  # top-level country is null; country_code is populated
    }


@dlt.resource(name="ticker", write_disposition="replace")
def ticker(row_limit: int | None = None) -> Iterator[dict]:
    count = 0
    for symbol in SYMBOLS:
        resp = requests.get(f"{BASE_URL}/tickers/{symbol}", params={"access_key": _access_key()}, timeout=30)
        resp.raise_for_status()
        yield _clean_ticker(resp.json())  # /tickers/{symbol} returns the ticker object at the top level
        count += 1
        if row_limit and count >= row_limit:
            return


@dlt.source
def tickers_source(row_limit: int | None = None):
    yield ticker(row_limit=row_limit)


tickers_pipeline = PipelineSpec(
    name="tickers",
    description="Marketstack ticker reference data for the tracked symbols (catalog / join table)",
    source=lambda p: tickers_source(row_limit=p.row_limit),  # reference: window ignored
    pipeline_name="marketstack_tickers",
    db_name="marketstack_tickers.duckdb",
    refresh="drop_resources",  # reference data — full replace each run
)
