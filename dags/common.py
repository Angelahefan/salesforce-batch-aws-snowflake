"""Shared task callables for the Salesforce CDC DAGs (Phase 3).

Pure-Python step functions with no Airflow import, so they are unit
testable locally and reusable from the Lambda runner. Each takes a
logical date (YYYY-MM-DD) and returns JSON-serializable recon evidence.

Environment:
  STORAGE_BACKEND   local | s3          (default local)
  S3_RAW_BUCKET     bucket for s3 backend
  CDC_PREFIX        key prefix          (default salesforce-cdc)
  SIMULATOR_DB_PATH simulator SQLite    (default state/simulator.db)
  INITIAL_LOAD_CUTOFF                   (default 2026-06-01T00:00:00Z)
  LOCAL_LANDING_ROOT / LOCAL_WAREHOUSE_PATH for the DuckDB dev path
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import date
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _storage():
    from ingestion.storage import get_storage

    return get_storage()


def _simulator():
    from salesforce_simulator.scenarios import Simulator

    return Simulator(os.getenv("SIMULATOR_DB_PATH", "state/simulator.db"))


def acquire_lock(**_ctx) -> str:
    from ingestion.storage import SourceLock

    lock = SourceLock(_storage())
    owner = lock.acquire()
    # Owner token is passed via XCom in Airflow; locally just returned.
    return owner


def release_lock(owner: str | None = None, **_ctx) -> bool:
    from ingestion.storage import SourceLock

    lock = SourceLock(_storage())
    if owner:
        lock.owner = owner
    return lock.release()


def prepare_source_state(logical_date: str, **_ctx) -> dict[str, Any]:
    sim = _simulator()
    try:
        seeded = sim.seed(date.fromisoformat(logical_date))
        return {"logical_date": logical_date, "seeded_entities": seeded,
                "entities": len(sim.entities())}
    finally:
        sim.close()


def generate_cdc(logical_date: str, **_ctx) -> dict[str, Any]:
    sim = _simulator()
    try:
        events = sim.run_day(date.fromisoformat(logical_date))
        return {"logical_date": logical_date, "events": len(events),
                "event_keys": [e.event_key for e in events]}
    finally:
        sim.close()


def extract_and_land(logical_date: str, **_ctx) -> dict[str, Any]:
    """Extract -> immutable landing -> manifest -> CAS checkpoint (§5.2)."""
    from ingestion.cdc_extract import extract_all_storage

    sim = _simulator()
    try:
        events = sim.outbox_events()
    finally:
        sim.close()
    return extract_all_storage(events, _storage(),
                               date.fromisoformat(logical_date))


def reconcile_landing(extract_result: dict[str, Any], **_ctx) -> dict:
    """Gate: raises on mismatch, blocking downstream publication."""
    from ingestion.config import get_cdc_prefix
    from ingestion.reconciliation import reconcile_batch
    from ingestion.storage import read_manifest

    storage = _storage()
    checks = []
    for row in extract_result["per_object"]:
        manifest_count = None
        if row["batch_id"]:
            manifest = read_manifest(storage, get_cdc_prefix(),
                                     row["object_name"],
                                     extract_result["run_date"],
                                     row["batch_id"])
            if manifest is None:
                raise RuntimeError(
                    f"manifest missing for {row['object_name']} "
                    f"batch {row['batch_id']}")
            manifest_count = manifest.event_count
        checks.append(reconcile_batch(row, manifest_count))
    return {"status": "passed", "checks": checks,
            "total_landed": extract_result["total_landed"]}


def load_local_raw(**_ctx) -> dict[str, Any]:
    """Phase 3 dev path: DuckDB raw load (Snowflake COPY is Phase 4)."""
    from ingestion.local_warehouse_loader import load_local_raw as load

    return load()


def run_dbt(target: str = "local", **_ctx) -> dict[str, Any]:
    result = subprocess.run(
        ["dbt", "build", "--project-dir", "dbt", "--profiles-dir", "dbt",
         "--target", target],
        cwd=ROOT, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        raise RuntimeError(f"dbt build failed:\n{result.stdout[-2000:]}\n"
                           f"{result.stderr[-2000:]}")
    return {"target": target, "status": "passed"}


def publish_recon(logical_date: str, recon: dict[str, Any], **_ctx) -> dict:
    """Persist run reconciliation evidence under manifests/run-recon/."""
    from ingestion.config import get_cdc_prefix

    key = (f"{get_cdc_prefix()}/manifests/run-recon/"
           f"run_date={logical_date}/recon.json")
    _storage().put_bytes(key, json.dumps(recon, indent=2, sort_keys=True,
                                         default=str).encode(),
                         "application/json")
    return {"recon_key": key, "status": recon.get("status")}


# -- bootstrap steps -------------------------------------------------------
def capture_boundary(logical_date: str, **_ctx) -> dict[str, Any]:
    """Record extract checkpoints before snapshot (capture-first, §4.2)."""
    from ingestion.events import OBJECTS
    from ingestion.storage import CheckpointStore

    store = CheckpointStore(_storage())
    return {"logical_date": logical_date,
            "checkpoints": {obj: store.read("extract", obj)[0]["replay_id"]
                            for obj in OBJECTS}}


def extract_snapshot(logical_date: str, **_ctx) -> dict[str, Any]:
    from bootstrap.snapshot import select_snapshot, write_snapshot_storage
    from ingestion.config import get_initial_load_cutoff

    sim = _simulator()
    try:
        sim.seed(date.fromisoformat(logical_date))
        rows = select_snapshot(sim.entities(), get_initial_load_cutoff())
    finally:
        sim.close()
    observed = f"{logical_date}T00:00:00Z"
    return write_snapshot_storage(rows, _storage(),
                                  get_initial_load_cutoff(), observed)


def validate_bootstrap(snapshot: dict[str, Any], **_ctx) -> dict[str, Any]:
    if snapshot["total_rows"] <= 0:
        raise RuntimeError("bootstrap snapshot is empty")
    return {"status": "passed", "snapshot_id": snapshot["snapshot_id"],
            "total_rows": snapshot["total_rows"],
            "closure_count": snapshot["closure_count"]}


def run_daily(logical_date: str) -> dict[str, Any]:
    """Whole daily flow without Airflow (Lambda runner / local drill).

    Missed-day catch-up: call once per missed logical date in order;
    simulator reruns are deterministic and extract checkpoints make each
    date's events land exactly once.
    """
    owner = acquire_lock()
    try:
        prepare_source_state(logical_date)
        generated = generate_cdc(logical_date)
        extracted = extract_and_land(logical_date)
        recon = reconcile_landing(extracted)
        published = publish_recon(logical_date, recon)
        return {"logical_date": logical_date, "generated": generated,
                "extract": extracted, "recon": recon,
                "published": published}
    finally:
        release_lock(owner)
