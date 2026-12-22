"""Manifest-driven Snowflake COPY loader (Phase 4, architecture §5.2/§5.3).

Flow per manifest (CDC batch or snapshot):
  1. Skip if OPS.BATCH_LOADS already has status='LOADED' for
     (batch_id, kind, object_name) -- idempotent retry, no duplicate COPY.
  2. COPY INTO RAW.CDC_EVENTS / RAW.INITIAL_SNAPSHOT from the external
     stage, explicit file list from the manifest, ON_ERROR=ABORT_STATEMENT.
     If COPY loads 0 (load-history skip) but RAW already holds exactly
     the manifest's rows for the batch, the batch counts as loaded.
  3. Record OPS.BATCH_LOADS + OPS.RUN_RECONCILIATION in the same
     transaction; commit.
  4. Only then advance the separate S3 load checkpoint (ADR-008). The
     extraction checkpoint is never touched here.

SQL generation is pure and unit-tested with a fake cursor; the Snowflake
connector is imported lazily so local/CI runs need no account. dbt is not
run from Lambda (zip size); run `dbt build --target prod` from a
workstation/CI after loading (see docs/snowflake-trial-runbook.md).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import uuid
from typing import Any

from ingestion.config import get_cdc_prefix
from ingestion.storage import CheckpointStore, Manifest, get_storage

DATABASE = "SALESFORCE_ANALYTICS_DB"
STAGE = f"{DATABASE}.RAW.SALESFORCE_CDC_STAGE"
FILE_FORMAT = f"{DATABASE}.RAW.PARQUET_FORMAT"
_SAFE_KEY = re.compile(r"^[A-Za-z0-9_./=+\-]+$")


class LoadError(RuntimeError):
    pass


def relative_key(key: str, prefix: str) -> str:
    """Stage-relative path for a manifest file key, validated."""
    prefix = prefix.strip("/")
    if not key.startswith(prefix + "/"):
        raise LoadError(f"manifest file outside stage prefix: {key!r}")
    rel = key[len(prefix) + 1:]
    if not _SAFE_KEY.match(rel) or ".." in rel.split("/"):
        raise LoadError(f"unsafe stage-relative key: {rel!r}")
    return rel


def _files_clause(manifest: Manifest, prefix: str) -> str:
    files = ", ".join(
        "'" + relative_key(entry["key"], prefix) + "'"
        for entry in manifest.files)
    if not files:
        raise LoadError(f"manifest {manifest.batch_id} has no files")
    return files


def build_copy_sql(manifest: Manifest, manifest_key: str,
                   prefix: str | None = None,
                   stage: str = STAGE) -> str:
    """COPY statement for one manifest. manifest_key is a bound literal
    inlined only after the same safe-key validation as file keys."""
    prefix = (prefix or get_cdc_prefix()).strip("/")
    if not _SAFE_KEY.match(manifest_key):
        raise LoadError(f"unsafe manifest key: {manifest_key!r}")
    files = _files_clause(manifest, prefix)
    if manifest.kind == "snapshot":
        return f"""COPY INTO {DATABASE}.RAW.INITIAL_SNAPSHOT (
    snapshot_id, object_name, record_id, scope_reason, system_modstamp,
    created_date, is_deleted, history_origin, observed_at,
    payload_json, payload, manifest_key, source_file, ingested_at)
FROM (
    SELECT $1:snapshot_id::VARCHAR, $1:object_name::VARCHAR,
           $1:record_id::VARCHAR, $1:scope_reason::VARCHAR,
           $1:system_modstamp::VARCHAR, $1:created_date::VARCHAR,
           $1:is_deleted::BOOLEAN, $1:history_origin::VARCHAR,
           $1:observed_at::VARCHAR, $1:payload_json::VARCHAR,
           PARSE_JSON($1:payload_json::VARCHAR),
           '{manifest_key}', METADATA$FILENAME, CURRENT_TIMESTAMP()
    FROM @{stage}
)
FILES = ({files})
FILE_FORMAT = (FORMAT_NAME = '{FILE_FORMAT}')
ON_ERROR = ABORT_STATEMENT"""
    if manifest.kind != "cdc_batch":
        raise LoadError(f"unknown manifest kind: {manifest.kind!r}")
    return f"""COPY INTO {DATABASE}.RAW.CDC_EVENTS (
    event_key, source, object_name, record_id, change_type,
    commit_timestamp, sequence_number, changed_fields_json, changed_fields,
    replay_id, schema_version, batch_id, payload_json, payload,
    manifest_key, source_file, ingested_at)
FROM (
    SELECT $1:event_key::VARCHAR, $1:source::VARCHAR,
           $1:object_name::VARCHAR, $1:record_id::VARCHAR,
           $1:change_type::VARCHAR, $1:commit_timestamp::VARCHAR,
           $1:sequence_number::NUMBER, $1:changed_fields_json::VARCHAR,
           PARSE_JSON($1:changed_fields_json::VARCHAR),
           $1:replay_id::NUMBER, $1:schema_version::NUMBER,
           $1:batch_id::VARCHAR, $1:payload_json::VARCHAR,
           PARSE_JSON($1:payload_json::VARCHAR),
           '{manifest_key}', METADATA$FILENAME, CURRENT_TIMESTAMP()
    FROM @{stage}
)
FILES = ({files})
FILE_FORMAT = (FORMAT_NAME = '{FILE_FORMAT}')
ON_ERROR = ABORT_STATEMENT"""


BATCH_LOOKUP_SQL = f"""
SELECT status, rows_loaded FROM {DATABASE}.OPS.BATCH_LOADS
WHERE batch_id = %s AND kind = %s AND object_name = %s
ORDER BY loaded_at DESC LIMIT 1"""

BATCH_INSERT_SQL = f"""
INSERT INTO {DATABASE}.OPS.BATCH_LOADS (
    batch_id, kind, object_name, run_date, manifest_key, status,
    files_loaded, rows_expected, rows_loaded,
    replay_id_from, replay_id_to, error_message)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"""

RAW_CDC_COUNT_SQL = f"""
SELECT COUNT(*) FROM {DATABASE}.RAW.CDC_EVENTS
WHERE batch_id = %s AND object_name = %s"""

RAW_SNAPSHOT_COUNT_SQL = f"""
SELECT COUNT(*) FROM {DATABASE}.RAW.INITIAL_SNAPSHOT
WHERE snapshot_id = %s"""

RECON_INSERT_SQL = f"""
INSERT INTO {DATABASE}.OPS.RUN_RECONCILIATION (
    run_id, batch_id, object_name, extracted_count, landed_count,
    loaded_count, unique_event_keys, duplicate_count, rejected_count,
    checkpoint_before, checkpoint_after, status)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"""


def discover_manifests(storage, prefix: str | None = None
                       ) -> list[tuple[str, Manifest]]:
    """All published manifests under <prefix>/manifests/, load order:
    snapshot first, then CDC by run_date/object/batch."""
    prefix = (prefix or get_cdc_prefix()).strip("/")
    found = []
    for key in storage.list_keys(f"{prefix}/manifests/"):
        if not key.endswith("/manifest.json"):
            continue
        raw = storage.get_bytes(key)
        if raw is None:
            continue
        found.append((key, Manifest.from_json(raw)))
    found.sort(key=lambda km: (0 if km[1].kind == "snapshot" else 1,
                               km[1].run_date, km[1].object_name,
                               km[1].batch_id))
    return found


def _rows_loaded(copy_rows: list[tuple]) -> int:
    """COPY result: (file, status, rows_parsed, rows_loaded, ...)."""
    return sum(int(r[3] or 0) for r in copy_rows if len(r) > 3)


def _raw_row_count(cursor, manifest: Manifest) -> int:
    """Rows already in RAW for this manifest's batch.

    Snapshot manifests carry object_name='__snapshot__' while RAW rows
    carry the real object names, so snapshots match on snapshot_id only.
    """
    if manifest.kind == "snapshot":
        cursor.execute(RAW_SNAPSHOT_COUNT_SQL, (manifest.batch_id,))
    else:
        cursor.execute(RAW_CDC_COUNT_SQL,
                       (manifest.batch_id, manifest.object_name))
    row = cursor.fetchone()
    return int(row[0] or 0) if row else 0


def _advance_load_checkpoint(checkpoints: CheckpointStore,
                             manifest: Manifest) -> None:
    if manifest.kind != "cdc_batch" or manifest.replay_id_to is None:
        return
    current, version = checkpoints.read("load", manifest.object_name)
    if int(manifest.replay_id_to) > int(current["replay_id"]):
        checkpoints.advance("load", manifest.object_name,
                            int(manifest.replay_id_to), version,
                            batch_id=manifest.batch_id)


def load_manifest(connection, manifest: Manifest, manifest_key: str,
                  checkpoints: CheckpointStore,
                  prefix: str | None = None,
                  run_id: str | None = None) -> dict[str, Any]:
    """Load one manifest idempotently; advance load checkpoint on success."""
    run_id = run_id or uuid.uuid4().hex
    cursor = connection.cursor()
    cursor.execute(BATCH_LOOKUP_SQL,
                   (manifest.batch_id, manifest.kind, manifest.object_name))
    existing = cursor.fetchone()
    if existing and existing[0] == "LOADED":
        # Retry after a crash between commit and checkpoint advance:
        # COPY is skipped, checkpoint is (re-)advanced idempotently.
        _advance_load_checkpoint(checkpoints, manifest)
        return {"batch_id": manifest.batch_id, "kind": manifest.kind,
                "object_name": manifest.object_name, "status": "SKIPPED",
                "rows_loaded": int(existing[1] or 0)}
    try:
        cursor.execute(build_copy_sql(manifest, manifest_key, prefix))
        copy_rows = cursor.fetchall()
        loaded = _rows_loaded(copy_rows)
        if loaded == 0 and manifest.event_count != 0:
            # Historical manual COPY (or a crash after COPY committed but
            # before the LOADED row): Snowflake load-history skips the
            # files, so COPY loads 0 even though the rows are in RAW and
            # OPS.BATCH_LOADS has no LOADED record. If RAW already holds
            # exactly the manifest's rows, treat the batch as loaded and
            # record LOADED below instead of failing on every retry.
            raw_rows = _raw_row_count(cursor, manifest)
            if raw_rows == manifest.event_count:
                loaded = raw_rows
        if loaded != manifest.event_count:
            raise LoadError(
                f"batch {manifest.batch_id}: COPY loaded {loaded} rows, "
                f"manifest expects {manifest.event_count}")
        cursor.execute(BATCH_INSERT_SQL, (
            manifest.batch_id, manifest.kind, manifest.object_name,
            manifest.run_date, manifest_key, "LOADED",
            len(manifest.files), manifest.event_count, loaded,
            manifest.replay_id_from, manifest.replay_id_to, None))
        cursor.execute(RECON_INSERT_SQL, (
            run_id, manifest.batch_id, manifest.object_name,
            manifest.event_count, manifest.event_count, loaded,
            manifest.unique_event_keys,
            manifest.event_count - manifest.unique_event_keys, 0,
            manifest.replay_id_from, manifest.replay_id_to, "LOADED"))
        connection.commit()
    except Exception as exc:
        connection.rollback()
        try:
            cursor.execute(BATCH_INSERT_SQL, (
                manifest.batch_id, manifest.kind, manifest.object_name,
                manifest.run_date, manifest_key, "FAILED",
                0, manifest.event_count, 0,
                manifest.replay_id_from, manifest.replay_id_to,
                str(exc)[:1000]))
            connection.commit()
        except Exception:  # noqa: BLE001 - best-effort FAILED audit row
            connection.rollback()
        raise
    _advance_load_checkpoint(checkpoints, manifest)
    return {"batch_id": manifest.batch_id, "kind": manifest.kind,
            "object_name": manifest.object_name, "status": "LOADED",
            "rows_loaded": loaded}


def load_all(connection, storage, prefix: str | None = None
             ) -> list[dict[str, Any]]:
    prefix = (prefix or get_cdc_prefix()).strip("/")
    checkpoints = CheckpointStore(storage, prefix)
    run_id = uuid.uuid4().hex
    return [load_manifest(connection, manifest, key, checkpoints,
                          prefix, run_id)
            for key, manifest in discover_manifests(storage, prefix)]


def connection():
    """Lazy connector import; credentials only from environment."""
    from snowflake.connector import connect

    return connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        role=os.getenv("SNOWFLAKE_LOADER_ROLE", "SALESFORCE_LOADER"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE",
                            "SALESFORCE_COMPUTE_XSMALL"),
        database=DATABASE,
        schema="RAW",
        # COPY + BATCH_LOADS + RUN_RECONCILIATION must commit atomically;
        # connector default autocommit=True would commit COPY on its own
        # and a crash before the LOADED row makes retries hit Snowflake
        # COPY load-history (loaded=0) and fail every day.
        autocommit=False,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true",
                        help="print COPY SQL for discovered manifests; "
                             "no Snowflake connection")
    args = parser.parse_args(argv)
    storage = get_storage()
    if args.dry_run:
        for key, manifest in discover_manifests(storage):
            print(f"-- {key}\n{build_copy_sql(manifest, key)};\n")
        return 0
    with connection() as conn:
        results = load_all(conn, storage)
    print(json.dumps(results, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
