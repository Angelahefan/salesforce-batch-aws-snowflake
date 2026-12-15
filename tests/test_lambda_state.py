"""Lambda simulator-state persistence to S3 (fake storage)."""

from __future__ import annotations

import importlib.util
import os
from pathlib import Path

import pytest

from ingestion.storage import LocalStorage, StaleWriterError

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location(
    "lambda_runner", ROOT / "lambda" / "runner.py")
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)

KEY = "salesforce-cdc/state/simulator/simulator.db"


@pytest.fixture
def fake_s3(tmp_path, monkeypatch):
    storage = LocalStorage(tmp_path / "bucket")
    monkeypatch.setenv("STORAGE_BACKEND", "s3")
    monkeypatch.setenv("SIMULATOR_DB_PATH", str(tmp_path / "simulator.db"))
    monkeypatch.setattr("ingestion.storage.get_storage", lambda: storage)
    return storage


def test_first_run_creates_state_in_s3(fake_s3, tmp_path):
    with runner._simulator_state("daily"):
        Path(os.environ["SIMULATOR_DB_PATH"]).write_bytes(b"db-v1")
    assert fake_s3.get_bytes(KEY) == b"db-v1"


def test_downloads_existing_and_uploads_update(fake_s3):
    fake_s3.put_bytes(KEY, b"db-v1")
    with runner._simulator_state("simulate"):
        db = Path(os.environ["SIMULATOR_DB_PATH"])
        assert db.read_bytes() == b"db-v1"
        db.write_bytes(b"db-v2")
    assert fake_s3.get_bytes(KEY) == b"db-v2"


def test_failed_step_does_not_overwrite(fake_s3):
    fake_s3.put_bytes(KEY, b"db-v1")
    with pytest.raises(RuntimeError), runner._simulator_state("daily"):
        Path(os.environ["SIMULATOR_DB_PATH"]).write_bytes(b"corrupt")
        raise RuntimeError("step failed")
    assert fake_s3.get_bytes(KEY) == b"db-v1"


def test_concurrent_writer_rejected(fake_s3):
    fake_s3.put_bytes(KEY, b"db-v1")
    with pytest.raises(StaleWriterError), runner._simulator_state("daily"):
        fake_s3.put_bytes(KEY, b"other-writer")
        Path(os.environ["SIMULATOR_DB_PATH"]).write_bytes(b"db-v2")
    assert fake_s3.get_bytes(KEY) == b"other-writer"


def test_local_backend_unchanged(tmp_path, monkeypatch):
    monkeypatch.setenv("STORAGE_BACKEND", "local")
    db = tmp_path / "simulator.db"
    db.write_bytes(b"local")
    monkeypatch.setenv("SIMULATOR_DB_PATH", str(db))
    with runner._simulator_state("daily"):
        assert db.read_bytes() == b"local"


def test_dbt_step_skips_state_sync(fake_s3):
    with runner._simulator_state("dbt"):
        pass
    assert fake_s3.get_bytes(KEY) is None
