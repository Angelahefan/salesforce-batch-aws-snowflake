"""Phase 4 Snowflake loader: SQL generation + fake-cursor idempotency."""

import pytest

from ingestion.snowflake_loader import (
    LoadError,
    build_copy_sql,
    discover_manifests,
    load_manifest,
    relative_key,
)
from ingestion.storage import CheckpointStore, LocalStorage, Manifest, publish_manifest

PREFIX = "salesforce-cdc"


def cdc_manifest(batch_id="abc123", replay_to=10, rows=3):
    return Manifest(
        batch_id=batch_id, object_name="Account", run_date="2026-12-16",
        files=[{"key": f"{PREFIX}/landing/object=Account/run_date=2026-12-16"
                       f"/batch_id={batch_id}/part-0000.parquet",
                "sha256": "x", "size": 1, "rows": rows}],
        event_count=rows, unique_event_keys=rows,
        replay_id_from=replay_to - rows, replay_id_to=replay_to,
        kind="cdc_batch")


def snapshot_manifest():
    return Manifest(
        batch_id="snap1", object_name="__snapshot__", run_date="2026-12-15",
        files=[{"key": f"{PREFIX}/bootstrap/snapshot_id=snap1"
                       "/object=Account/part-0000.parquet",
                "sha256": "x", "size": 1, "rows": 5}],
        event_count=5, unique_event_keys=5,
        replay_id_from=None, replay_id_to=None, kind="snapshot")


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self._rows = []

    def execute(self, sql, params=None):
        self.conn.statements.append((sql, params))
        if "FROM SALESFORCE_ANALYTICS_DB.OPS.BATCH_LOADS" in sql:
            self._rows = [self.conn.existing] if self.conn.existing else []
        elif "COUNT(*) FROM SALESFORCE_ANALYTICS_DB.RAW." in sql:
            self._rows = [(self.conn.raw_rows,)]
        elif sql.strip().startswith("COPY INTO"):
            if self.conn.fail_copy:
                raise RuntimeError("copy boom")
            rows = self.conn.copy_rows
            self._rows = [("f.parquet", "LOADED", rows, rows)]
        else:
            self._rows = []

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return self._rows


class FakeConnection:
    def __init__(self, existing=None, copy_rows=3, fail_copy=False,
                 raw_rows=0):
        self.existing = existing
        self.copy_rows = copy_rows
        self.fail_copy = fail_copy
        self.raw_rows = raw_rows
        self.statements = []
        self.commits = 0
        self.rollbacks = 0

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


@pytest.fixture()
def checkpoints(tmp_path):
    return CheckpointStore(LocalStorage(tmp_path), PREFIX)


def test_copy_sql_cdc():
    sql = build_copy_sql(cdc_manifest(), f"{PREFIX}/manifests/m.json", PREFIX)
    assert "COPY INTO SALESFORCE_ANALYTICS_DB.RAW.CDC_EVENTS" in sql
    assert "PARSE_JSON($1:payload_json::VARCHAR)" in sql
    assert ("FILES = ('landing/object=Account/run_date=2026-12-16"
            "/batch_id=abc123/part-0000.parquet')") in sql
    assert "ON_ERROR = ABORT_STATEMENT" in sql


def test_copy_sql_snapshot():
    sql = build_copy_sql(snapshot_manifest(), f"{PREFIX}/manifests/m.json",
                         PREFIX)
    assert "COPY INTO SALESFORCE_ANALYTICS_DB.RAW.INITIAL_SNAPSHOT" in sql
    assert "bootstrap/snapshot_id=snap1/object=Account/part-0000.parquet" in sql


def test_relative_key_rejects_outside_prefix_and_traversal():
    with pytest.raises(LoadError):
        relative_key("other/file.parquet", PREFIX)
    with pytest.raises(LoadError):
        relative_key(f"{PREFIX}/../secret.parquet", PREFIX)


def test_load_advances_load_checkpoint_only_after_copy(checkpoints):
    conn = FakeConnection(copy_rows=3)
    result = load_manifest(conn, cdc_manifest(),
                           f"{PREFIX}/manifests/m.json", checkpoints, PREFIX)
    assert result["status"] == "LOADED"
    record, _ = checkpoints.read("load", "Account")
    assert record["replay_id"] == 10
    extract, _ = checkpoints.read("extract", "Account")
    assert extract["replay_id"] == 0  # ADR-008: untouched
    assert conn.commits == 1


def test_already_loaded_skips_copy_but_advances_checkpoint(checkpoints):
    conn = FakeConnection(existing=("LOADED", 3))
    result = load_manifest(conn, cdc_manifest(),
                           f"{PREFIX}/manifests/m.json", checkpoints, PREFIX)
    assert result["status"] == "SKIPPED"
    assert not any(s.strip().startswith("COPY")
                   for s, _ in conn.statements)
    record, _ = checkpoints.read("load", "Account")
    assert record["replay_id"] == 10


def test_copy_failure_no_checkpoint_advance(checkpoints):
    conn = FakeConnection(fail_copy=True)
    with pytest.raises(RuntimeError):
        load_manifest(conn, cdc_manifest(), f"{PREFIX}/manifests/m.json",
                      checkpoints, PREFIX)
    record, _ = checkpoints.read("load", "Account")
    assert record["replay_id"] == 0
    assert conn.rollbacks >= 1
    failed = [p for s, p in conn.statements
              if "INSERT INTO SALESFORCE_ANALYTICS_DB.OPS.BATCH_LOADS" in s
              and p and p[5] == "FAILED"]
    assert failed


def test_row_count_mismatch_fails(checkpoints):
    conn = FakeConnection(copy_rows=2)
    with pytest.raises(LoadError):
        load_manifest(conn, cdc_manifest(), f"{PREFIX}/manifests/m.json",
                      checkpoints, PREFIX)
    record, _ = checkpoints.read("load", "Account")
    assert record["replay_id"] == 0


def test_copy_loaded_zero_but_raw_complete_counts_as_loaded(checkpoints):
    # Historical manual COPY: rows in RAW, load-history makes COPY load 0,
    # no LOADED row in OPS.BATCH_LOADS. Must record LOADED, not fail daily.
    conn = FakeConnection(copy_rows=0, raw_rows=3)
    result = load_manifest(conn, cdc_manifest(),
                           f"{PREFIX}/manifests/m.json", checkpoints, PREFIX)
    assert result["status"] == "LOADED"
    assert result["rows_loaded"] == 3
    count_sql = [(s, p) for s, p in conn.statements
                 if "COUNT(*) FROM SALESFORCE_ANALYTICS_DB.RAW.CDC_EVENTS"
                 in s]
    assert count_sql and count_sql[0][1] == ("abc123", "Account")
    loaded = [p for s, p in conn.statements
              if "INSERT INTO SALESFORCE_ANALYTICS_DB.OPS.BATCH_LOADS" in s
              and p and p[5] == "LOADED"]
    assert loaded and loaded[0][8] == 3
    record, _ = checkpoints.read("load", "Account")
    assert record["replay_id"] == 10
    assert conn.commits == 1


def test_snapshot_copy_loaded_zero_but_raw_complete(checkpoints):
    conn = FakeConnection(copy_rows=0, raw_rows=5)
    result = load_manifest(conn, snapshot_manifest(),
                           f"{PREFIX}/manifests/m.json", checkpoints, PREFIX)
    assert result["status"] == "LOADED"
    assert result["rows_loaded"] == 5
    count_sql = [(s, p) for s, p in conn.statements
                 if "COUNT(*) FROM SALESFORCE_ANALYTICS_DB.RAW."
                    "INITIAL_SNAPSHOT" in s]
    assert count_sql and count_sql[0][1] == ("snap1",)


def test_copy_loaded_zero_and_raw_incomplete_still_fails(checkpoints):
    conn = FakeConnection(copy_rows=0, raw_rows=2)
    with pytest.raises(LoadError):
        load_manifest(conn, cdc_manifest(),
                      f"{PREFIX}/manifests/m.json", checkpoints, PREFIX)
    record, _ = checkpoints.read("load", "Account")
    assert record["replay_id"] == 0
    failed = [p for s, p in conn.statements
              if "INSERT INTO SALESFORCE_ANALYTICS_DB.OPS.BATCH_LOADS" in s
              and p and p[5] == "FAILED"]
    assert failed


def test_discover_manifests_snapshot_first(tmp_path):
    storage = LocalStorage(tmp_path)
    publish_manifest(storage, PREFIX, cdc_manifest())
    publish_manifest(storage, PREFIX, snapshot_manifest())
    found = discover_manifests(storage, PREFIX)
    assert [m.kind for _, m in found] == ["snapshot", "cdc_batch"]
