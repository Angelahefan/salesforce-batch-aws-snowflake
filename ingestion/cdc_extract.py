"""Local CDC extraction: replay_id checkpoint -> Hive-partitioned Parquet.

Architecture section 5.2 (Phase 1 local form): deterministic batch_id,
atomic temp-then-rename write, extract checkpoint advances only after
durable output. A crash after landing but before checkpoint replays the
same range into the same batch path, adding no new unique event_keys.
Phase 3 adds S3 manifests/checksums/locking; the Snowflake load watermark
stays separate (ADR-008).
"""

from __future__ import annotations

import hashlib
import json
import os
from collections import Counter
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.events import OBJECTS, CdcEvent

EVENT_SCHEMA = pa.schema([
    ("event_key", pa.string()),
    ("source", pa.string()),
    ("object_name", pa.string()),
    ("record_id", pa.string()),
    ("change_type", pa.string()),
    ("commit_timestamp", pa.string()),
    ("sequence_number", pa.int64()),
    ("changed_fields_json", pa.string()),
    ("replay_id", pa.int64()),
    ("schema_version", pa.int64()),
    ("batch_id", pa.string()),
    ("payload_json", pa.string()),
])


def _checkpoint_path(checkpoint_dir: Path, object_name: str) -> Path:
    return checkpoint_dir / f"{object_name}.json"


def read_checkpoint(checkpoint_dir: str | Path, object_name: str) -> int:
    path = _checkpoint_path(Path(checkpoint_dir), object_name)
    if not path.exists():
        return 0
    return int(json.loads(path.read_text())["replay_id"])


def _write_checkpoint(checkpoint_dir: Path, object_name: str, replay_id: int):
    checkpoint_dir.mkdir(parents=True, exist_ok=True)
    path = _checkpoint_path(checkpoint_dir, object_name)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps({"object_name": object_name,
                               "replay_id": replay_id}))
    os.replace(tmp, path)


def batch_id_for(object_name: str, events: list[CdcEvent]) -> str:
    material = object_name + "|" + "|".join(e.event_key for e in events)
    return hashlib.sha256(material.encode("utf-8")).hexdigest()[:16]


def _event_rows(events: list[CdcEvent], batch_id: str) -> list[dict[str, Any]]:
    return [{
        "event_key": e.event_key, "source": e.source,
        "object_name": e.object_name, "record_id": e.record_id,
        "change_type": e.change_type.value,
        "commit_timestamp": e.commit_timestamp,
        "sequence_number": e.sequence_number,
        "changed_fields_json": json.dumps(list(e.changed_fields)),
        "replay_id": int(e.replay_id), "schema_version": e.schema_version,
        "batch_id": batch_id,
        "payload_json": json.dumps(e.payload, sort_keys=True),
    } for e in events]


def extract_object(
    events: list[CdcEvent],
    object_name: str,
    landing_root: str | Path,
    checkpoint_dir: str | Path,
    run_date: date,
    limit: int = 10_000,
    _fail_before_checkpoint: bool = False,
) -> dict[str, Any]:
    """Extract one object's next bounded replay range. Returns recon counts."""
    checkpoint_dir = Path(checkpoint_dir)
    before = read_checkpoint(checkpoint_dir, object_name)
    pending = sorted(
        (e for e in events
         if e.object_name == object_name and int(e.replay_id) > before),
        key=lambda e: int(e.replay_id),
    )[:limit]
    if not pending:
        return {"object_name": object_name, "extracted": 0, "landed": 0,
                "checkpoint_before": before, "checkpoint_after": before,
                "batch_id": None, "by_change_type": {}}

    batch_id = batch_id_for(object_name, pending)
    out_dir = (Path(landing_root) / "landing" / f"object={object_name}"
               / f"run_date={run_date.isoformat()}" / f"batch_id={batch_id}")
    out_dir.mkdir(parents=True, exist_ok=True)
    out_file = out_dir / "part-0000.parquet"
    if not out_file.exists():  # retry after crash reuses landed batch
        table = pa.Table.from_pylist(_event_rows(pending, batch_id),
                                     schema=EVENT_SCHEMA)
        tmp = out_dir / "part-0000.parquet.tmp"
        pq.write_table(table, tmp)
        os.replace(tmp, out_file)

    if _fail_before_checkpoint:
        raise RuntimeError("injected crash after landing, before checkpoint")

    after = int(pending[-1].replay_id)
    _write_checkpoint(checkpoint_dir, object_name, after)
    return {
        "object_name": object_name,
        "extracted": len(pending),
        "landed": len(pending),
        "unique_event_keys": len({e.event_key for e in pending}),
        "checkpoint_before": before,
        "checkpoint_after": after,
        "batch_id": batch_id,
        "path": str(out_file),
        "by_change_type": dict(Counter(e.change_type.value for e in pending)),
    }


def extract_all(
    events: list[CdcEvent],
    landing_root: str | Path,
    checkpoint_dir: str | Path,
    run_date: date,
    limit: int = 10_000,
) -> dict[str, Any]:
    per_object = [
        extract_object(events, obj, landing_root, checkpoint_dir, run_date,
                       limit=limit)
        for obj in OBJECTS
    ]
    return {
        "run_date": run_date.isoformat(),
        "total_extracted": sum(r["extracted"] for r in per_object),
        "total_landed": sum(r["landed"] for r in per_object),
        "per_object": per_object,
    }
