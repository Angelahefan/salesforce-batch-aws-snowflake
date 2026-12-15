"""Scoped initial-load snapshot + bootstrap overlap reconciliation.

Architecture §4: cutoff on system_modstamp (created OR modified), parent
relationship closure labelled separately, snapshot stored apart from CDC
events, no invented CREATE events, baseline provenance preserved.
"""

from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.events import CdcEvent, apply_events, order_events, parse_ts

# Child object -> (parent object, foreign-key field)
PARENTS = {
    "Contact": ("Account", "account_id"),
    "Opportunity": ("Account", "account_id"),
    "OpportunityLineItem": ("Opportunity", "opportunity_id"),
}

SNAPSHOT_SCHEMA = pa.schema([
    ("snapshot_id", pa.string()),
    ("object_name", pa.string()),
    ("record_id", pa.string()),
    ("scope_reason", pa.string()),
    ("system_modstamp", pa.string()),
    ("created_date", pa.string()),
    ("is_deleted", pa.bool_()),
    ("history_origin", pa.string()),
    ("observed_at", pa.string()),
    ("payload_json", pa.string()),
])


def select_snapshot(
    entities: Iterable[dict[str, Any]], cutoff: str
) -> list[dict[str, Any]]:
    """Rows with system_modstamp >= cutoff, plus required parent closure."""
    cutoff_dt = parse_ts(cutoff)
    by_key = {(e["object_name"], e["id"]): e for e in entities}
    selected: dict[tuple[str, str], dict[str, Any]] = {}
    for key, entity in by_key.items():
        if parse_ts(entity["system_modstamp"]) >= cutoff_dt:
            selected[key] = {**entity, "scope_reason": "CUTOFF"}
    # Relationship closure: walk parents of selected rows until stable.
    queue = list(selected.values())
    while queue:
        entity = queue.pop()
        parent = PARENTS.get(entity["object_name"])
        if not parent:
            continue
        parent_object, fk = parent
        parent_key = (parent_object, entity.get(fk))
        if parent_key in by_key and parent_key not in selected:
            row = {**by_key[parent_key], "scope_reason": "RELATIONSHIP_CLOSURE"}
            selected[parent_key] = row
            queue.append(row)
    return sorted(selected.values(), key=lambda r: (r["object_name"], r["id"]))


def snapshot_id_for(rows: list[dict[str, Any]], cutoff: str) -> str:
    material = cutoff + "|" + "|".join(
        f"{r['object_name']}:{r['id']}:{r['system_modstamp']}:{r['scope_reason']}"
        for r in rows
    )
    return hashlib.sha256(material.encode("utf-8")).hexdigest()[:16]


def write_snapshot(
    rows: list[dict[str, Any]],
    root: str | Path,
    cutoff: str,
    observed_at: str,
) -> dict[str, Any]:
    """Write immutable per-object Parquet under bootstrap/snapshot_id=<id>/.

    Idempotent: an existing snapshot with the same deterministic id is
    verified and returned, never rewritten.
    """
    parse_ts(observed_at)
    snapshot_id = snapshot_id_for(rows, cutoff)
    base = Path(root) / "bootstrap" / f"snapshot_id={snapshot_id}"
    metadata_path = base / "metadata.json"
    counts: dict[str, int] = {}
    for row in rows:
        counts[row["object_name"]] = counts.get(row["object_name"], 0) + 1
    metadata = {
        "snapshot_id": snapshot_id,
        "initial_load_cutoff": cutoff,
        "snapshot_observed_at": observed_at,
        "history_origin": "INITIAL_SNAPSHOT",
        "counts_by_object": counts,
        "closure_count": sum(
            1 for r in rows if r["scope_reason"] == "RELATIONSHIP_CLOSURE"),
        "total_rows": len(rows),
    }
    if metadata_path.exists():
        existing = json.loads(metadata_path.read_text())
        if existing["total_rows"] != len(rows):
            raise RuntimeError(f"snapshot {snapshot_id} exists with other content")
        return {**existing, "path": str(base), "rewritten": False}

    for object_name in sorted(counts):
        obj_rows = [r for r in rows if r["object_name"] == object_name]
        table = pa.Table.from_pylist(
            [{
                "snapshot_id": snapshot_id,
                "object_name": object_name,
                "record_id": r["id"],
                "scope_reason": r["scope_reason"],
                "system_modstamp": r["system_modstamp"],
                "created_date": r["created_date"],
                "is_deleted": bool(r.get("is_deleted", False)),
                "history_origin": "INITIAL_SNAPSHOT",
                "observed_at": observed_at,
                "payload_json": json.dumps(
                    {k: v for k, v in r.items()
                     if k not in ("object_name", "scope_reason")},
                    sort_keys=True),
            } for r in obj_rows],
            schema=SNAPSHOT_SCHEMA,
        )
        out_dir = base / f"object={object_name}"
        out_dir.mkdir(parents=True, exist_ok=True)
        tmp = out_dir / "part-0000.parquet.tmp"
        pq.write_table(table, tmp)
        os.replace(tmp, out_dir / "part-0000.parquet")
    base.mkdir(parents=True, exist_ok=True)
    tmp_meta = base / "metadata.json.tmp"
    tmp_meta.write_text(json.dumps(metadata, indent=2, sort_keys=True))
    os.replace(tmp_meta, metadata_path)
    return {**metadata, "path": str(base), "rewritten": True}


def reconcile_overlap(
    snapshot_rows: list[dict[str, Any]],
    buffered_events: Iterable[CdcEvent],
    observed_at: str,
) -> dict[str, Any]:
    """Baseline from snapshot, then buffered CDC in source order.

    Returns current state (incl. tombstones), active-only view, and history
    inputs: one INITIAL_SNAPSHOT baseline entry per snapshot row (valid from
    observed time, never backdated) followed by CDC entries.
    """
    baseline = {
        (r["object_name"], r["id"]): {
            k: v for k, v in r.items()
            if k not in ("object_name", "scope_reason")
        }
        for r in snapshot_rows
    }
    events = order_events(buffered_events)
    current = apply_events(baseline, events)
    history_inputs = [
        {
            "object_name": obj, "record_id": rid,
            "history_origin": "INITIAL_SNAPSHOT",
            "valid_from": observed_at,
            "history_complete_from": observed_at,
            "is_deleted": bool(row.get("is_deleted", False)),
        }
        for (obj, rid), row in sorted(baseline.items())
    ] + [
        {
            "object_name": e.object_name, "record_id": e.record_id,
            "history_origin": "CDC", "valid_from": e.commit_timestamp,
            "change_type": e.change_type.value, "event_key": e.event_key,
        }
        for e in events
    ]
    return {
        "current": current,
        "active": {k: v for k, v in current.items() if not v.get("is_deleted")},
        "history_inputs": history_inputs,
        "buffered_event_count": len(events),
    }


def write_snapshot_storage(rows, storage, cutoff, observed_at, prefix=None):
    """Phase 3: immutable snapshot objects + manifest via storage adapter.

    Same deterministic snapshot_id and layout as write_snapshot, under
    <prefix>/bootstrap/snapshot_id=<id>/object=<obj>/part-0000.parquet.
    Rerun with identical rows rewrites nothing (put_immutable no-op).
    """
    import io

    from ingestion.config import get_cdc_prefix
    from ingestion.storage import Manifest, publish_manifest, put_immutable

    parse_ts(observed_at)
    prefix = (prefix or get_cdc_prefix()).strip("/")
    snapshot_id = snapshot_id_for(rows, cutoff)
    counts: dict[str, int] = {}
    for row in rows:
        counts[row["object_name"]] = counts.get(row["object_name"], 0) + 1
    files = []
    for object_name in sorted(counts):
        obj_rows = [r for r in rows if r["object_name"] == object_name]
        table = pa.Table.from_pylist(
            [{
                "snapshot_id": snapshot_id, "object_name": object_name,
                "record_id": r["id"], "scope_reason": r["scope_reason"],
                "system_modstamp": r["system_modstamp"],
                "created_date": r["created_date"],
                "is_deleted": bool(r.get("is_deleted", False)),
                "history_origin": "INITIAL_SNAPSHOT",
                "observed_at": observed_at,
                "payload_json": json.dumps(
                    {k: v for k, v in r.items()
                     if k not in ("object_name", "scope_reason")},
                    sort_keys=True),
            } for r in obj_rows], schema=SNAPSHOT_SCHEMA)
        buffer = io.BytesIO()
        pq.write_table(table, buffer)
        key = (f"{prefix}/bootstrap/snapshot_id={snapshot_id}"
               f"/object={object_name}/part-0000.parquet")
        landed = put_immutable(storage, key, buffer.getvalue())
        files.append({"key": key, "sha256": landed["sha256"],
                      "size": landed["size"], "rows": len(obj_rows)})
    metadata = {
        "snapshot_id": snapshot_id, "initial_load_cutoff": cutoff,
        "snapshot_observed_at": observed_at,
        "history_origin": "INITIAL_SNAPSHOT",
        "counts_by_object": counts,
        "closure_count": sum(1 for r in rows
                             if r["scope_reason"] == "RELATIONSHIP_CLOSURE"),
        "total_rows": len(rows), "files": files,
    }
    put_immutable(
        storage,
        f"{prefix}/bootstrap/snapshot_id={snapshot_id}/metadata.json",
        json.dumps(metadata, indent=2, sort_keys=True).encode(),
        "application/json")
    publish_manifest(storage, prefix, Manifest(
        batch_id=snapshot_id, object_name="__snapshot__",
        run_date=observed_at[:10], files=files, event_count=len(rows),
        unique_event_keys=len(rows), replay_id_from=None, replay_id_to=None,
        kind="snapshot",
        extra={"initial_load_cutoff": cutoff,
               "closure_count": metadata["closure_count"],
               "counts_by_object": counts}))
    return metadata
