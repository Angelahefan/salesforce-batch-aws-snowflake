"""Phase 3: storage adapter, manifests, CAS checkpoints, locks, recovery."""

import io
import json
from datetime import date

import pyarrow.parquet as pq
import pytest

from bootstrap.snapshot import select_snapshot, write_snapshot_storage
from ingestion.cdc_extract import extract_object_storage
from ingestion.storage import (
    CheckpointStore,
    ImmutableObjectConflict,
    LocalStorage,
    LockHeldError,
    S3Storage,
    SourceLock,
    StaleWriterError,
    put_immutable,
    read_manifest,
    verify_manifest_files,
)
from salesforce_simulator.scenarios import Simulator

PREFIX = "salesforce-cdc"
RUN = date(2026, 7, 6)


@pytest.fixture()
def storage(tmp_path):
    return LocalStorage(tmp_path / "bucket")


@pytest.fixture()
def events(tmp_path):
    sim = Simulator(tmp_path / "sim.db")
    sim.seed(date(2026, 7, 5))
    sim.run_day(RUN)
    outbox = sim.outbox_events()
    sim.close()
    return outbox


# -- adapter basics ---------------------------------------------------------
def test_local_put_get_list_immutable(storage):
    assert storage.get_bytes("a/b.txt") is None
    put_immutable(storage, "a/b.txt", b"hello")
    put_immutable(storage, "a/b.txt", b"hello")  # same content: no-op
    with pytest.raises(ImmutableObjectConflict):
        put_immutable(storage, "a/b.txt", b"different")
    assert storage.get_bytes("a/b.txt") == b"hello"
    assert storage.list_keys("a") == ["a/b.txt"]
    assert storage.head("a/b.txt")["size"] == 5


class FakeS3Client:
    """Minimal S3 with conditional-write semantics; no AWS calls."""

    def __init__(self):
        self.objects = {}

    def _err(self, code):
        error = Exception(code)
        error.response = {"Error": {"Code": code}}
        return error

    def put_object(self, Bucket, Key, Body, **kwargs):
        if kwargs.get("IfNoneMatch") == "*" and Key in self.objects:
            raise self._err("PreconditionFailed")
        if "IfMatch" in kwargs:
            current = self.objects.get(Key)
            if current is None or current[1] != kwargs["IfMatch"]:
                raise self._err("PreconditionFailed")
        import hashlib
        etag = hashlib.md5(Body).hexdigest()
        self.objects[Key] = (Body, etag)
        return {"ETag": f'"{etag}"'}

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise self._err("NoSuchKey")
        return {"Body": io.BytesIO(self.objects[Key][0])}

    def head_object(self, Bucket, Key):
        if Key not in self.objects:
            raise self._err("404")
        body, etag = self.objects[Key]
        return {"ETag": f'"{etag}"', "ContentLength": len(body)}

    def list_objects_v2(self, Bucket, Prefix, **kwargs):
        return {"Contents": [{"Key": k} for k in sorted(self.objects)
                             if k.startswith(Prefix)],
                "IsTruncated": False}

    def delete_object(self, Bucket, Key):
        self.objects.pop(Key, None)


def test_s3_backend_conditional_writes_and_cas():
    storage = S3Storage("bucket", client=FakeS3Client())
    put_immutable(storage, "k.txt", b"v1")
    with pytest.raises(ImmutableObjectConflict):
        put_immutable(storage, "k.txt", b"v2")
    store = CheckpointStore(storage, PREFIX)
    _, version = store.read("extract", "Contact")
    store.advance("extract", "Contact", 10, version, batch_id="b1")
    record, version2 = store.read("extract", "Contact")
    assert record["replay_id"] == 10 and version2
    with pytest.raises(StaleWriterError):
        store.advance("extract", "Contact", 11, version)  # stale version
    store.advance("extract", "Contact", 11, version2)
    assert store.read("extract", "Contact")[0]["replay_id"] == 11
    assert storage.list_keys(PREFIX)


def test_extract_and_load_checkpoints_separate(storage):
    store = CheckpointStore(storage, PREFIX)
    _, v = store.read("extract", "Account")
    store.advance("extract", "Account", 42, v)
    # Load watermark untouched by extract advance (ADR-008).
    assert store.read("load", "Account")[0]["replay_id"] == 0
    _, lv = store.read("load", "Account")
    store.advance("load", "Account", 40, lv)
    assert store.read("extract", "Account")[0]["replay_id"] == 42


def test_stale_writer_rejected_local(storage):
    store = CheckpointStore(storage, PREFIX)
    _, v0 = store.read("extract", "Contact")
    store.advance("extract", "Contact", 5, v0)
    with pytest.raises(StaleWriterError):
        store.advance("extract", "Contact", 6, v0)
    # Idempotent retry at/below current with current version is a no-op.
    _, v1 = store.read("extract", "Contact")
    assert store.advance("extract", "Contact", 5, v1)["replay_id"] == 5


def test_single_writer_lock(storage):
    first, second = SourceLock(storage), SourceLock(storage)
    first.acquire()
    with pytest.raises(LockHeldError):
        second.acquire()
    assert second.release() is False  # not owner
    assert first.release() is True
    second.acquire()
    assert second.release() is True


# -- extract protocol + crash recovery --------------------------------------
def _landed_keys(storage):
    keys = set()
    for key in storage.list_keys(f"{PREFIX}/landing"):
        table = pq.read_table(io.BytesIO(storage.get_bytes(key)))
        keys.update(table.column("event_key").to_pylist())
    return keys


@pytest.mark.parametrize("fail_at", ["before_manifest", "after_manifest",
                                     "after_checkpoint"])
def test_crash_points_recover_without_duplication(storage, events, fail_at):
    contact = [e for e in events if e.object_name == "Contact"]
    with pytest.raises(RuntimeError):
        extract_object_storage(events, "Contact", storage, RUN,
                               _fail_at=fail_at)
    result = extract_object_storage(events, "Contact", storage, RUN)
    if fail_at == "after_checkpoint":
        assert result["extracted"] == 0  # already advanced; nothing re-landed
    else:
        assert result["landed"] == len(contact)
    assert _landed_keys(storage) == {e.event_key for e in contact}
    manifest_keys = storage.list_keys(f"{PREFIX}/manifests")
    assert len(manifest_keys) == 1
    manifest = read_manifest(storage, PREFIX, "Contact", RUN.isoformat(),
                             manifest_keys[0].split("batch_id=")[1]
                             .split("/")[0])
    assert verify_manifest_files(storage, manifest) == []
    assert manifest.event_count == len(contact)
    assert manifest.replay_id_to == max(e.replay_id for e in contact)
    store = CheckpointStore(storage, PREFIX)
    assert store.read("extract", "Contact")[0]["replay_id"] == \
        manifest.replay_id_to
    # Full retry: no new objects, no new unique keys.
    before = storage.list_keys(PREFIX)
    assert extract_object_storage(events, "Contact", storage,
                                  RUN)["extracted"] == 0
    assert storage.list_keys(PREFIX) == before


def test_snapshot_storage_immutable_and_manifest(storage, tmp_path):
    sim = Simulator(tmp_path / "sim.db")
    sim.seed(date(2026, 7, 5))
    rows = select_snapshot(sim.entities(), "2026-06-01T00:00:00Z")
    sim.close()
    first = write_snapshot_storage(rows, storage, "2026-06-01T00:00:00Z",
                                   "2026-07-05T00:00:00Z")
    keys_after_first = storage.list_keys(PREFIX)
    second = write_snapshot_storage(rows, storage, "2026-06-01T00:00:00Z",
                                    "2026-07-05T00:00:00Z")
    assert second["snapshot_id"] == first["snapshot_id"]
    assert storage.list_keys(PREFIX) == keys_after_first  # nothing rewritten
    assert first["closure_count"] == 1
    manifest = read_manifest(storage, PREFIX, "__snapshot__", "2026-07-05",
                             first["snapshot_id"])
    assert manifest.kind == "snapshot"
    assert verify_manifest_files(storage, manifest) == []
    json.dumps(first)
