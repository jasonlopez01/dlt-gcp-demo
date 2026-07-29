"""Spotify genre charts pipeline: `spotify_genre_charts`.

Top tracks per (genre, market) from the Spotify Web API Search endpoint, in Spotify's result order
(relevance/popularity). The app-token (Client Credentials) endpoints only return the *current*
state — there's no historical date-range query — so this is a forward-only snapshot: each run
appends the current chart stamped with an `as_of` timestamp, accumulating how genre charts differ
by market and drift over time (append; no cursor/backfill, so `--start/--end` doesn't apply).

`genre:` is a Spotify search field filter; niche microgenres may return few or no tracks in a given
market, which is fine — that (genre, market) pair just contributes fewer rows. Flat scalar schema,
staged as jsonl by default. Auth is a Client Credentials bearer token (see utils.spotify_auth); the
client id/secret live in Secret Manager.
"""

from collections.abc import Iterator
from datetime import UTC, datetime

import dlt

from dlt_gcp_demo.dlt.base import PipelineSpec
from dlt_gcp_demo.dlt.http_client import request_json
from dlt_gcp_demo.utils.spotify_auth import get_access_token

SEARCH_URL = "https://api.spotify.com/v1/search"
CHART_SIZE = 50  # target top-N tracks per (genre, market)
PAGE_LIMIT = 10  # effective max results/page for genre-filtered track search (limit>=12 -> 400
# "Invalid limit", despite the docs' stated 50), so we page with offset up to CHART_SIZE

# Hardcoded dimensions (like weather.CITIES / marketstack.SYMBOLS).
GENRES = ["hip-hop", "rap", "chillwave", "neo-psychedelic", "indie surf", "alternative hip-hop"]
MARKETS = ["US", "SE"]


def _clean(track: dict, genre: str, market: str, rank: int, as_of: datetime) -> dict:
    """Map one search-result track to a flat snapshot row."""
    artists = track.get("artists") or []
    primary = artists[0] if artists else {}
    return {
        "as_of": as_of,
        "genre": genre,
        "market": market,
        "rank": rank,  # 1-based position in the (genre, market) result order
        "track_id": track.get("id"),
        "track_name": track.get("name"),
        "artist_id": primary.get("id"),
        "artist_name": primary.get("name"),
        "artist_names": ", ".join(a.get("name", "") for a in artists),
        "album_name": (track.get("album") or {}).get("name"),
        "release_date": (track.get("album") or {}).get("release_date"),
        "explicit": track.get("explicit"),
        "duration_ms": track.get("duration_ms"),
    }


def _search_tracks(genre: str, market: str) -> Iterator[dict]:
    """Yield up to CHART_SIZE tracks for a (genre, market), paging the Search endpoint by offset.

    HTTP via the shared seam; the bearer token is cached across calls (see utils.spotify_auth). A
    page shorter than requested means the genre's results are exhausted (niche microgenres may
    return a single short page, or none) — stop there.
    """
    fetched = 0
    while fetched < CHART_SIZE:
        page = min(PAGE_LIMIT, CHART_SIZE - fetched)
        body = request_json(
            "GET",
            SEARCH_URL,
            params={"q": f'genre:"{genre}"', "type": "track", "market": market, "limit": page, "offset": fetched},
            headers={"Authorization": f"Bearer {get_access_token()}"},
            timeout=30,
        )
        items = (body.get("tracks") or {}).get("items") or []
        yield from items
        fetched += len(items)
        if len(items) < page:  # exhausted this genre's results
            return


@dlt.resource(name="genre_chart_tracks", write_disposition="append")
def genre_chart_tracks(as_of: datetime) -> Iterator[dict]:
    for genre in GENRES:
        for market in MARKETS:
            for rank, track in enumerate(_search_tracks(genre, market), start=1):
                yield _clean(track, genre, market, rank, as_of)


@dlt.source
def spotify_genre_charts_source():
    as_of = datetime.now(UTC)  # one snapshot timestamp for the whole run
    yield genre_chart_tracks(as_of)


spotify_genre_charts_pipeline = PipelineSpec(
    name="spotify_genre_charts",
    description="Spotify top tracks per genre & market (US, SE), appended each run as an 'as of' snapshot",
    source=lambda p: spotify_genre_charts_source(),  # forward-only snapshot: window ignored
    pipeline_name="spotify_genre_charts",
    db_name="spotify_genre_charts.duckdb",
    refresh=None,  # append snapshots — don't drop prior runs
)
