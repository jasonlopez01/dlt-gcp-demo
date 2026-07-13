"""Unit tests for the per-pipeline run lock (local file backend)."""

import os

import pytest

from dlt_gcp_demo.config.app_config import APP_CONFIG
from dlt_gcp_demo.utils.run_lock import ConcurrentRunError, pipeline_run_lock


@pytest.fixture(autouse=True)
def locks_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(APP_CONFIG, "LOCAL_PIPELINES_DIR", str(tmp_path))
    return tmp_path / ".locks"


def test_second_acquire_rejected_while_held():
    with pipeline_run_lock("demo"):
        with pytest.raises(ConcurrentRunError, match="already running"):
            with pipeline_run_lock("demo"):
                pass


def test_lock_released_after_block(locks_dir):
    with pipeline_run_lock("demo"):
        assert (locks_dir / "demo.lock").exists()
    assert not (locks_dir / "demo.lock").exists()
    with pipeline_run_lock("demo"):  # reacquire works
        pass


def test_lock_released_on_exception(locks_dir):
    with pytest.raises(RuntimeError, match="boom"):
        with pipeline_run_lock("demo"):
            raise RuntimeError("boom")
    assert not (locks_dir / "demo.lock").exists()


def test_different_pipelines_do_not_conflict():
    with pipeline_run_lock("demo"):
        with pipeline_run_lock("other"):
            pass


def test_stale_lock_is_broken(locks_dir):
    # an orphaned lock from a crashed run, aged far past the TTL
    locks_dir.mkdir(parents=True, exist_ok=True)
    (locks_dir / "demo.lock").write_text("orphan from a crashed run")
    old = 10_000_000  # epoch-ish mtime: far past the TTL
    os.utime(locks_dir / "demo.lock", (old, old))

    with pipeline_run_lock("demo"):  # stale lock broken and reacquired
        pass


def test_fresh_lock_is_not_broken(locks_dir):
    locks_dir.mkdir(parents=True, exist_ok=True)
    (locks_dir / "demo.lock").write_text("held by someone else")  # fresh mtime
    with pytest.raises(ConcurrentRunError):
        with pipeline_run_lock("demo"):
            pass
