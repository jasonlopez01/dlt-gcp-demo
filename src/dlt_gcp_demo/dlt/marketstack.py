"""Marketstack pipelines: `stocks` and `tickers`.

- `stocks` — end-of-day prices + splits + dividends for a set of symbols. All three are
  time series keyed by date and get adjusted/revised after publication, so they're incremental
  (shared `incremental_rows` loop + `merge`) with a lookback window to re-apply late corrections.
- `tickers` — ticker reference metadata for the same symbols (a small catalog / join table);
  reference data, so it's a full replace.

The Marketstack API key is resolved from GCP Secret Manager at run time (config holds the secret
*id*, not the key). Flat scalar schemas -> parquet.
"""

from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta

import dlt
from dlt.common.exceptions import TerminalValueError

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.dlt.base import LoadWindow, PipelineSpec, incremental_rows
from dlt_gcp_demo.dlt.http_client import request_json
from dlt_gcp_demo.utils.gcp_secrets import get_secret

BASE_URL = "https://api.marketstack.com/v1"
SYMBOLS = ["AAPL", "MSFT", "GOOGL", "AMZN", "NVDA", "TSLA"]
PAGE_LIMIT = 1000  # marketstack max page size
LOOKBACK_DAYS = 3  # stocks get revised (splits/dividends/corrections) — re-scan the last few days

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
        body = request_json(
            "GET",
            f"{BASE_URL}/{path}",
            params={"access_key": _access_key(), "limit": PAGE_LIMIT, "offset": offset, **params},
            timeout=30,
        )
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
    window: LoadWindow | None,
) -> Iterator[dict]:
    """Incrementally load a date-keyed endpoint through the shared `incremental_rows` loop.

    Records are cleaned to flat rows with a `date` (trading day) cursor/key; `merge` on
    (symbol, date) keeps the re-fetched lookback overlap idempotent while applying revisions.
    """

    def fetch(start_dt: datetime, end_dt: datetime) -> Iterator[dict]:
        for record in _fetch_paginated(
            path,
            symbols=",".join(SYMBOLS),
            date_from=start_dt.date().isoformat(),
            date_to=end_dt.date().isoformat(),
            sort="ASC",
        ):
            yield clean(record)

    yield from incremental_rows(
        fetch,
        cursor_from_row=lambda r: r["date"],
        default_start=datetime.now(UTC) - timedelta(days=backfill_days),
        lookback_days=LOOKBACK_DAYS,
        window=window,
        state_key="last_date",
    )


def _clean_eod(r: dict) -> dict:
    return {"symbol": r["symbol"], "date": r["date"][:10], **{f: r.get(f) for f in EOD_FIELDS}}


def _clean_split(r: dict) -> dict:
    return {"symbol": r["symbol"], "date": r["date"][:10], "split_factor": r.get("split_factor")}


def _clean_dividend(r: dict) -> dict:
    return {"symbol": r["symbol"], "date": r["date"][:10], "dividend": r.get("dividend")}


@dlt.resource(name="stock_eod", write_disposition="merge", primary_key=("symbol", "date"), parallelized=True)
def stock_eod(window: LoadWindow | None = None) -> Iterator[dict]:
    yield from _incremental_by_date("eod", EOD_BACKFILL_DAYS, _clean_eod, window)


@dlt.resource(name="stock_splits", write_disposition="merge", primary_key=("symbol", "date"), parallelized=True)
def stock_splits(window: LoadWindow | None = None) -> Iterator[dict]:
    yield from _incremental_by_date("splits", SPLITS_BACKFILL_DAYS, _clean_split, window)


@dlt.resource(name="stock_dividends", write_disposition="merge", primary_key=("symbol", "date"), parallelized=True)
def stock_dividends(window: LoadWindow | None = None) -> Iterator[dict]:
    yield from _incremental_by_date("dividends", DIVIDENDS_BACKFILL_DAYS, _clean_dividend, window)


@dlt.source
def stocks_source(window: LoadWindow | None = None):
    yield stock_eod(window=window)
    yield stock_splits(window=window)
    yield stock_dividends(window=window)


stocks_pipeline = PipelineSpec(
    name="stocks",
    description="Marketstack EOD prices, splits & dividends (AAPL, MSFT, GOOGL, AMZN, NVDA, TSLA)",
    source=lambda p: stocks_source(window=p.window),
    pipeline_name="marketstack",
    db_name="marketstack.duckdb",
    refresh=None,  # incremental: preserve the date cursor + existing rows across runs
    incremental=True,  # date cursor; backfillable via --start/--end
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
def ticker() -> Iterator[dict]:
    for symbol in SYMBOLS:
        body = request_json("GET", f"{BASE_URL}/tickers/{symbol}", params={"access_key": _access_key()}, timeout=30)
        yield _clean_ticker(body)  # /tickers/{symbol} returns the ticker object at the top level


@dlt.source
def tickers_source():
    yield ticker()


tickers_pipeline = PipelineSpec(
    name="tickers",
    description="Marketstack ticker reference data for the tracked symbols (catalog / join table)",
    source=lambda p: tickers_source(),  # reference: window ignored
    pipeline_name="marketstack_tickers",
    db_name="marketstack_tickers.duckdb",
    refresh="drop_resources",  # reference data — full replace each run
)
