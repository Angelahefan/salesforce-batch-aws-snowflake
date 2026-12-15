"""Phase 1 tests: envelope, simulator, bootstrap snapshot, extract."""

import json
from datetime import date

import pyarrow.parquet as pq
import pytest

from bootstrap.snapshot import reconcile_overlap, select_snapshot, write_snapshot
from ingestion.cdc_extract import extract_all, extract_object, read_checkpoint
from ingestion.events import (
    CdcEvent,
    ChangeType,
    apply_event,
    apply_events,
    dedupe_events,
    order_events,
)
from salesforce_simulator.scenarios import Simulator

CUTOFF = "2026-06-01T00:00:00Z"
OBSERVED = "2026-07-05T00:00:00Z"


def make_event(**overrides):
    base = {
        "source": "simulator", "object_name": "Contact", "record_id": "CON-1",
        "change_type": ChangeType.UPDATE,
        "commit_timestamp": "2026-07-06T01:01:00Z", "sequence_number": 1,
        "changed_fields": ("title",), "replay_id": 1,
        "payload": {"id": "CON-1", "title": "Director"},
    }
    base.update(overrides)
    return CdcEvent(**base)


@pytest.fixture()
def sim(tmp_path):
    simulator = Simulator(tmp_path / "sim.db")
    simulator.seed(date(2026, 7, 5))
    yield simulator
    simulator.close()


# -- envelope -------------------------------------------------------------
def test_event_key_stable_and_validated():
    assert make_event().event_key == make_event().event_key
    assert make_event().event_key != make_event(sequence_number=2).event_key
    with pytest.raises(ValueError):
        make_event(object_name="Lead")
    with pytest.raises(ValueError):
        make_event(commit_timestamp="2026-07-06T01:01:00")  # naive


def test_partial_update_absent_keeps_null_clears():
    state = {"id": "CON-1", "title": "Manager", "email": "a@example.test"}
    updated = apply_event(state, make_event())
    assert updated["title"] == "Director"
    assert updated["email"] == "a@example.test"  # absent = unchanged
    cleared = apply_event(
        updated, make_event(sequence_number=2, payload={"email": None}))
    assert cleared["email"] is None  # explicit null = cleared
    assert cleared["title"] == "Director"


def test_delete_tombstone_and_undelete():
    state = {"id": "CON-1", "title": "Manager", "is_deleted": False}
    deleted = apply_event(state, make_event(
        change_type=ChangeType.DELETE,
        payload={"id": "CON-1", "is_deleted": True}))
    assert deleted["is_deleted"] is True
    assert deleted["title"] == "Manager"  # retained for history joins
    restored = apply_event(deleted, make_event(
        change_type=ChangeType.UNDELETE, sequence_number=2,
        payload={"id": "CON-1", "title": "Manager", "is_deleted": False}))
    assert restored["is_deleted"] is False


def test_duplicates_and_out_of_order():
    e1 = make_event(sequence_number=1, payload={"title": "A"})
    e2 = make_event(sequence_number=2,
                    commit_timestamp="2026-07-06T01:02:00Z",
                    payload={"title": "B"})
    shuffled = [e2, e1, e2, e1]
    assert len(dedupe_events(shuffled)) == 2
    assert [e.sequence_number for e in order_events(shuffled)] == [1, 2]
    state = apply_events({("Contact", "CON-1"): {"id": "CON-1"}}, shuffled)
    assert state[("Contact", "CON-1")]["title"] == "B"


# -- simulator ------------------------------------------------------------
def test_seed_straddles_cutoff_and_emits_no_events(sim):
    assert sim.outbox_events() == []
    ids = {(e["object_name"], e["id"]) for e in sim.entities()}
    assert ("Account", "ACC-OLD-001") in ids
    assert ("Account", "ACC-OUT-001") in ids


def test_two_logical_days_deterministic_rerun(sim, tmp_path):
    day1 = sim.run_day(date(2026, 7, 6))
    day2 = sim.run_day(date(2026, 7, 7))
    assert day1 and day2
    types = {e.change_type for e in day1}
    assert ChangeType.CREATE in types
    assert ChangeType.UPDATE in types
    assert ChangeType.DELETE in types
    assert ChangeType.UNDELETE in types
    # Rerun same logical dates: identical events, nothing new.
    assert [e.event_key for e in sim.run_day(date(2026, 7, 6))] == \
        [e.event_key for e in day1]
    assert len(sim.outbox_events()) == len(day1) + len(day2)
    # Fresh simulator, same dates: identical event sequence.
    other = Simulator(tmp_path / "other.db")
    other.seed(date(2026, 7, 5))
    assert [e.event_key for e in other.run_day(date(2026, 7, 6))] == \
        [e.event_key for e in day1]
    other.close()


def test_simulator_atomicity_crash_rolls_back(sim):
    before = sim.entities()
    with pytest.raises(RuntimeError):
        sim.run_day(date(2026, 7, 6), _fail_after_mutations=True)
    assert sim.entities() == before
    assert sim.outbox_events() == []
    # Day can be rerun cleanly after crash.
    assert sim.run_day(date(2026, 7, 6))


# -- bootstrap snapshot ---------------------------------------------------
def test_snapshot_cutoff_and_relationship_closure(sim):
    rows = select_snapshot(sim.entities(), CUTOFF)
    by_id = {(r["object_name"], r["id"]): r["scope_reason"] for r in rows}
    assert by_id[("Account", "ACC-OLD-UPDATED")] == "CUTOFF"
    assert by_id[("Account", "ACC-NEW-001")] == "CUTOFF"
    assert by_id[("Account", "ACC-OLD-001")] == "RELATIONSHIP_CLOSURE"
    assert ("Account", "ACC-OUT-001") not in by_id
    assert ("Opportunity", "OPP-OUT-001") not in by_id
    assert ("Contact", "CON-OLD-001") not in by_id  # old, not a parent
    assert by_id[("Opportunity", "OPP-NEW-001")] == "CUTOFF"


def test_snapshot_configurable_cutoff(sim):
    rows = select_snapshot(sim.entities(), "2026-07-01T00:00:00Z")
    ids = {(r["object_name"], r["id"]) for r in rows}
    assert ("Account", "ACC-NEW-001") not in ids  # June, before July cutoff
    assert ("Account", "ACC-OLD-UPDATED") in ids


def test_snapshot_write_immutable_idempotent(sim, tmp_path):
    rows = select_snapshot(sim.entities(), CUTOFF)
    first = write_snapshot(rows, tmp_path, CUTOFF, OBSERVED)
    assert first["rewritten"] is True
    assert first["closure_count"] == 1
    parquet = list((tmp_path / "bootstrap").rglob("*.parquet"))
    assert len(parquet) == first["counts_by_object"].__len__()
    table = pq.read_table(parquet[0])
    assert "scope_reason" in table.column_names
    second = write_snapshot(rows, tmp_path, CUTOFF, OBSERVED)
    assert second["rewritten"] is False
    assert second["snapshot_id"] == first["snapshot_id"]


def test_overlap_deleted_contact_absent_active_present_history(sim):
    rows = select_snapshot(sim.entities(), CUTOFF)
    events = sim.run_day(date(2026, 7, 6)) + sim.run_day(date(2026, 7, 7))
    result = reconcile_overlap(rows, events, OBSERVED)
    assert ("Contact", "CON-DEL-001") not in result["active"]
    assert result["current"][("Contact", "CON-DEL-001")]["is_deleted"]
    baseline = [h for h in result["history_inputs"]
                if h["history_origin"] == "INITIAL_SNAPSHOT"]
    assert baseline and all(h["valid_from"] == OBSERVED for h in baseline)
    cdc = [h for h in result["history_inputs"] if h["history_origin"] == "CDC"]
    assert any(h["record_id"] == "CON-DEL-001"
               and h["change_type"] == "DELETE" for h in cdc)
    # No fabricated pre-bootstrap versions.
    assert all(h["valid_from"] >= OBSERVED for h in baseline)


# -- extract --------------------------------------------------------------
def test_extract_checkpoint_and_retry_no_new_unique(sim, tmp_path):
    sim.run_day(date(2026, 7, 6))
    events = sim.outbox_events()
    landing, checkpoints = tmp_path / "landing_root", tmp_path / "cp"
    recon = extract_all(events, landing, checkpoints, date(2026, 7, 6))
    assert recon["total_extracted"] == len(events)
    assert recon["total_landed"] == len(events)
    files = list(landing.rglob("*.parquet"))
    assert files and all("object=" in str(f) and "batch_id=" in str(f)
                         for f in files)
    keys = set()
    for f in files:
        keys.update(pq.read_table(f).column("event_key").to_pylist())
    assert keys == {e.event_key for e in events}
    # Retry: checkpoints advanced, nothing re-extracted.
    retry = extract_all(events, landing, checkpoints, date(2026, 7, 6))
    assert retry["total_extracted"] == 0


def test_extract_crash_after_landing_before_checkpoint(sim, tmp_path):
    sim.run_day(date(2026, 7, 6))
    events = sim.outbox_events()
    landing, checkpoints = tmp_path / "root", tmp_path / "cp"
    with pytest.raises(RuntimeError):
        extract_object(events, "Contact", landing, checkpoints,
                       date(2026, 7, 6), _fail_before_checkpoint=True)
    assert read_checkpoint(checkpoints, "Contact") == 0
    landed = list(landing.rglob("*.parquet"))
    assert len(landed) == 1
    # Retry same range: same batch file reused, checkpoint then advances.
    result = extract_object(events, "Contact", landing, checkpoints,
                            date(2026, 7, 6))
    assert result["checkpoint_after"] > 0
    assert list(landing.rglob("*.parquet")) == landed
    keys = pq.read_table(landed[0]).column("event_key").to_pylist()
    assert len(keys) == len(set(keys)) == result["unique_event_keys"]


def test_recon_counts_by_change_type(sim, tmp_path):
    events = sim.run_day(date(2026, 7, 6))
    recon = extract_all(events, tmp_path / "r", tmp_path / "cp",
                        date(2026, 7, 6))
    total_by_type = {}
    for row in recon["per_object"]:
        for change, count in row["by_change_type"].items():
            total_by_type[change] = total_by_type.get(change, 0) + count
    assert total_by_type["DELETE"] == 1
    assert total_by_type["UNDELETE"] == 1
    assert sum(total_by_type.values()) == len(events)
    json.dumps(recon)  # recon output is serializable evidence
