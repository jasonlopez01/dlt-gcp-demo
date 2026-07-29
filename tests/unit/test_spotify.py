"""Unit tests for the spotify_genre_charts pipeline (mocked HTTP + token, no network, no GCP).

Two layers, mirroring the repo's style:
- pure transforms (`_clean`, empty-result handling) tested directly — fast, no dlt context;
- one end-to-end append-snapshot load into a tmp duckdb with request_json + the token mocked,
  through the real runner (see test_runner_e2e.py).
"""

from datetime import UTC, datetime
from unittest.mock import patch

import duckdb
import pytest

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.dlt import registry, spotify
from dlt_gcp_demo.dlt.base import RunParams, dataset_name


def _track(i: int) -> dict:
    return {
        "id": f"t{i}",
        "name": f"Track {i}",
        "artists": [{"id": f"a{i}", "name": f"Artist {i}"}, {"id": "feat", "name": "Featured"}],
        "album": {"name": f"Album {i}", "release_date": "2024-01-01"},
        "explicit": bool(i % 2),
        "duration_ms": 200000 + i,
    }


def _search_body(n: int = 3) -> dict:
    return {"tracks": {"items": [_track(i) for i in range(1, n + 1)]}}


# ── pure transforms ──


def test_clean_maps_track_to_flat_snapshot_row():
    as_of = datetime(2026, 7, 28, tzinfo=UTC)
    row = spotify._clean(_track(1), "hip-hop", "US", 1, as_of)
    assert row == {
        "as_of": as_of,
        "genre": "hip-hop",
        "market": "US",
        "rank": 1,
        "track_id": "t1",
        "track_name": "Track 1",
        "artist_id": "a1",
        "artist_name": "Artist 1",
        "artist_names": "Artist 1, Featured",
        "album_name": "Album 1",
        "release_date": "2024-01-01",
        "explicit": True,
        "duration_ms": 200001,
    }


def test_search_tolerates_empty_results():
    # niche (genre, market) pairs can return nothing — that must yield an empty list, not raise
    with (
        patch.object(spotify, "get_access_token", return_value="tok"),
        patch.object(spotify, "request_json", return_value={"tracks": {"items": []}}),
    ):
        assert list(spotify._search_tracks("chillwave", "SE")) == []


# ── end-to-end append-snapshot load into duckdb (HTTP + token mocked) ──


@pytest.fixture
def pipelines_dir(tmp_path, monkeypatch):
    """Isolate dlt state + the duckdb file into a per-test tmp dir (destination stays duckdb)."""
    monkeypatch.setattr(APP_CONFIG, "LOCAL_PIPELINES_DIR", str(tmp_path))
    return tmp_path


def _count(name: str, table: str) -> int:
    con = duckdb.connect(f"{APP_CONFIG.LOCAL_PIPELINES_DIR}/{name}.duckdb", read_only=True)
    try:
        return con.execute(f"select count(*) from {dataset_name(name)}.{table}").fetchone()[0]
    finally:
        con.close()


def test_end_to_end_append_snapshot_accumulates(pipelines_dir):
    # every (genre, market) search returns the same 3 tracks: 6 genres x 2 markets x 3 = 36 rows/run
    with (
        patch.object(spotify, "get_access_token", return_value="tok"),
        patch.object(spotify, "request_json", return_value=_search_body(3)),
    ):
        first = registry.run_pipeline("spotify_genre_charts")
        registry.run_pipeline("spotify_genre_charts")  # append: a second snapshot accumulates
    assert first.row_counts == {"genre_chart_tracks": 36}
    assert _count("spotify_genre_charts", "genre_chart_tracks") == 72


def test_row_limit_caps_the_snapshot(pipelines_dir):
    with (
        patch.object(spotify, "get_access_token", return_value="tok"),
        patch.object(spotify, "request_json", return_value=_search_body(3)),
    ):
        result = registry.run_pipeline("spotify_genre_charts", RunParams(row_limit=5))
    assert result.row_counts == {"genre_chart_tracks": 5}
