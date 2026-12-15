"""Storage adapter: local filesystem or S3 (architecture §5).

One key-based interface for landing, bootstrap snapshots, manifests,
checkpoints and locks. Keys are POSIX-style relative paths under a prefix
(default ``salesforce-cdc/``); the local backend maps them under
``LOCAL_S3_ROOT/<bucket>/`` so local layout mirrors S3 layout.

Durability protocol (§5.2): write data objects -> publish immutable
manifest -> CAS-advance the extraction checkpoint. The Snowflake load
watermark is a separate record (ADR-008).

Conditional writes: S3 ``IfNoneMatch``/``IfMatch``; locally ``O_EXCL``
creation and version-checked atomic replace under a guard file.
"""

from __future__ import annotations

import hashlib
import json
import os
import time
import uuid
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Protocol, Self

from .config import (
    get_aws_region,
    get_bucket,
    get_cdc_prefix,
    get_local_s3_root,
    get_storage_backend,
)


class StorageError(RuntimeError):
    pass


class ImmutableObjectConflict(StorageError):
    """An immutable key already exists with different content."""


class StaleWriterError(StorageError):
    """Compare-and-swap failed: another writer advanced the record first."""


class LockHeldError(StorageError):
    """Single-writer lock is held by another owner and not yet expired."""


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _clean_key(key: str) -> str:
    key = key.strip("/")
    if not key or ".." in Path(key).parts:
        raise ValueError(f"invalid storage key: {key!r}")
    return key


class StorageBackend(Protocol):
    def put_bytes(self, key: str, data: bytes,
                  content_type: str = "application/octet-stream") -> str: ...
    def put_bytes_if_absent(self, key: str, data: bytes,
                            content_type: str = "application/octet-stream"
                            ) -> str | None: ...
    def put_bytes_if_match(self, key: str, data: bytes, version: str,
                           content_type: str = "application/octet-stream"
                           ) -> str | None: ...
    def get_bytes(self, key: str) -> bytes | None: ...
    def head(self, key: str) -> dict[str, Any] | None: ...
    def list_keys(self, prefix: str) -> list[str]: ...
    def delete(self, key: str) -> None: ...


class LocalStorage:
    """Filesystem backend; version token is the content SHA-256."""

    def __init__(self, root: str | Path):
        self.root = Path(root)

    def _path(self, key: str) -> Path:
        return self.root / _clean_key(key)

    def put_bytes(self, key, data, content_type="application/octet-stream"):
        path = self._path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + f".tmp-{uuid.uuid4().hex[:8]}")
        tmp.write_bytes(data)
        os.replace(tmp, path)
        return sha256_hex(data)

    def put_bytes_if_absent(self, key, data,
                            content_type="application/octet-stream"):
        path = self._path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            return None
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
        return sha256_hex(data)

    def put_bytes_if_match(self, key, data, version,
                           content_type="application/octet-stream"):
        path = self._path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        guard = path.with_name(path.name + ".cas-lock")
        fd = None
        for _ in range(100):
            try:
                fd = os.open(guard, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
                break
            except FileExistsError:
                time.sleep(0.01)
        if fd is None:
            raise StorageError(f"CAS guard busy for {key}")
        try:
            current = self.get_bytes(key)
            if current is None or sha256_hex(current) != version:
                return None
            return self.put_bytes(key, data, content_type)
        finally:
            os.close(fd)
            guard.unlink(missing_ok=True)

    def get_bytes(self, key):
        path = self._path(key)
        return path.read_bytes() if path.is_file() else None

    def head(self, key):
        data = self.get_bytes(key)
        if data is None:
            return None
        return {"version": sha256_hex(data), "size": len(data)}

    def list_keys(self, prefix):
        prefix = prefix.strip("/")
        if not self.root.exists():
            return []
        return sorted(
            key for p in self.root.rglob("*") if p.is_file()
            and ".tmp-" not in p.name and not p.name.endswith(".cas-lock")
            for key in [str(p.relative_to(self.root)).replace(os.sep, "/")]
            if key.startswith(prefix))

    def delete(self, key):
        self._path(key).unlink(missing_ok=True)


class S3Storage:
    """S3 backend; boto3 imported lazily, client injectable for tests."""

    def __init__(self, bucket: str, client: Any = None,
                 region: str | None = None):
        self.bucket = bucket
        if client is None:
            import boto3

            client = boto3.client("s3", region_name=region or get_aws_region())
        self.client = client

    @staticmethod
    def _code(error: Exception) -> str:
        return str(getattr(error, "response", {}).get("Error", {})
                   .get("Code", ""))

    def _put(self, key, data, content_type, **extra):
        resp = self.client.put_object(
            Bucket=self.bucket, Key=_clean_key(key), Body=data,
            ContentType=content_type, ServerSideEncryption="AES256", **extra)
        return str(resp.get("ETag", sha256_hex(data))).strip('"')

    def put_bytes(self, key, data, content_type="application/octet-stream"):
        return self._put(key, data, content_type)

    def put_bytes_if_absent(self, key, data,
                            content_type="application/octet-stream"):
        try:
            return self._put(key, data, content_type, IfNoneMatch="*")
        except Exception as error:
            if self._code(error) in {"PreconditionFailed", "412",
                                     "ConditionalRequestConflict"}:
                return None
            raise

    def put_bytes_if_match(self, key, data, version,
                           content_type="application/octet-stream"):
        try:
            return self._put(key, data, content_type, IfMatch=version)
        except Exception as error:
            if self._code(error) in {"PreconditionFailed", "412",
                                     "ConditionalRequestConflict"}:
                return None
            raise

    def get_bytes(self, key):
        try:
            resp = self.client.get_object(Bucket=self.bucket,
                                          Key=_clean_key(key))
        except Exception as error:
            if self._code(error) in {"NoSuchKey", "404", "NotFound"}:
                return None
            raise
        return resp["Body"].read()

    def head(self, key):
        try:
            resp = self.client.head_object(Bucket=self.bucket,
                                           Key=_clean_key(key))
        except Exception as error:
            if self._code(error) in {"404", "NotFound", "NoSuchKey"}:
                return None
            raise
        return {"version": str(resp["ETag"]).strip('"'),
                "size": int(resp["ContentLength"])}

    def list_keys(self, prefix):
        keys, token = [], None
        while True:
            kwargs = {"Bucket": self.bucket, "Prefix": _clean_key(prefix)}
            if token:
                kwargs["ContinuationToken"] = token
            resp = self.client.list_objects_v2(**kwargs)
            keys.extend(obj["Key"] for obj in resp.get("Contents", []))
            if not resp.get("IsTruncated"):
                return sorted(keys)
            token = resp["NextContinuationToken"]

    def delete(self, key):
        self.client.delete_object(Bucket=self.bucket, Key=_clean_key(key))


def get_storage(backend: str | None = None) -> StorageBackend:
    backend = backend or get_storage_backend()
    if backend == "s3":
        return S3Storage(get_bucket())
    if backend == "local":
        return LocalStorage(get_local_s3_root() / get_bucket())
    raise ValueError(f"unknown STORAGE_BACKEND: {backend!r}")


def put_immutable(storage: StorageBackend, key: str, data: bytes,
                  content_type: str = "application/octet-stream") -> dict:
    """Write once. Same content again is a no-op; different raises."""
    version = storage.put_bytes_if_absent(key, data, content_type)
    if version is not None:
        return {"key": key, "sha256": sha256_hex(data), "size": len(data),
                "version": version, "created": True}
    existing = storage.get_bytes(key)
    if existing is None or sha256_hex(existing) != sha256_hex(data):
        raise ImmutableObjectConflict(
            f"immutable object {key} exists with different content")
    return {"key": key, "sha256": sha256_hex(data), "size": len(data),
            "version": sha256_hex(data), "created": False}


@dataclass
class Manifest:
    batch_id: str
    object_name: str
    run_date: str
    files: list[dict[str, Any]]  # key, sha256, size, rows
    event_count: int
    unique_event_keys: int
    replay_id_from: int | None
    replay_id_to: int | None
    by_change_type: dict[str, int] = field(default_factory=dict)
    kind: str = "cdc_batch"
    extra: dict[str, Any] = field(default_factory=dict)

    def to_json(self) -> bytes:
        return json.dumps(asdict(self), indent=2, sort_keys=True).encode()

    @classmethod
    def from_json(cls, raw: bytes) -> Manifest:
        return cls(**json.loads(raw))


def manifest_key(prefix: str, manifest: Manifest) -> str:
    return (f"{prefix.strip('/')}/manifests/object={manifest.object_name}"
            f"/run_date={manifest.run_date}/batch_id={manifest.batch_id}"
            "/manifest.json")


def publish_manifest(storage: StorageBackend, prefix: str,
                     manifest: Manifest) -> dict:
    return put_immutable(storage, manifest_key(prefix, manifest),
                         manifest.to_json(), "application/json")


def read_manifest(storage: StorageBackend, prefix: str, object_name: str,
                  run_date: str, batch_id: str) -> Manifest | None:
    key = (f"{prefix.strip('/')}/manifests/object={object_name}"
           f"/run_date={run_date}/batch_id={batch_id}/manifest.json")
    raw = storage.get_bytes(key)
    return Manifest.from_json(raw) if raw is not None else None


def verify_manifest_files(storage: StorageBackend,
                          manifest: Manifest) -> list[str]:
    problems = []
    for entry in manifest.files:
        data = storage.get_bytes(entry["key"])
        if data is None:
            problems.append(f"missing:{entry['key']}")
        elif sha256_hex(data) != entry["sha256"]:
            problems.append(f"checksum:{entry['key']}")
    return problems


class CheckpointStore:
    """Versioned JSON records advanced only via compare-and-swap.

    kind='extract' and kind='load' are separate records (ADR-008); a stale
    writer holding an old version is rejected, never merged.
    """

    def __init__(self, storage: StorageBackend, prefix: str | None = None):
        self.storage = storage
        self.prefix = (prefix or get_cdc_prefix()).strip("/")

    def _key(self, kind: str, object_name: str) -> str:
        if kind not in ("extract", "load"):
            raise ValueError(f"unknown checkpoint kind: {kind!r}")
        return f"{self.prefix}/state/checkpoints/{kind}/{object_name}.json"

    def read(self, kind: str, object_name: str) -> tuple[dict, str | None]:
        key = self._key(kind, object_name)
        raw = self.storage.get_bytes(key)
        if raw is None:
            return {"object_name": object_name, "replay_id": 0,
                    "version": 0}, None
        return json.loads(raw), self.storage.head(key)["version"]

    def advance(self, kind: str, object_name: str, replay_id: int,
                expected_version: str | None,
                batch_id: str | None = None) -> dict:
        current, current_version = self.read(kind, object_name)
        if int(replay_id) <= int(current["replay_id"]):
            if expected_version in (None, current_version):
                return current  # idempotent retry
            raise StaleWriterError(
                f"{kind} checkpoint {object_name}: stale writer")
        if expected_version != current_version:
            raise StaleWriterError(
                f"{kind} checkpoint {object_name}: expected version "
                f"{expected_version!r}, current {current_version!r}")
        record = {"object_name": object_name, "replay_id": int(replay_id),
                  "version": int(current["version"]) + 1,
                  "batch_id": batch_id, "kind": kind}
        raw = json.dumps(record, sort_keys=True).encode()
        key = self._key(kind, object_name)
        if current_version is None:
            new_version = self.storage.put_bytes_if_absent(
                key, raw, "application/json")
        else:
            new_version = self.storage.put_bytes_if_match(
                key, raw, current_version, "application/json")
        if new_version is None:
            raise StaleWriterError(
                f"{kind} checkpoint {object_name}: CAS failed")
        return record


class SourceLock:
    """Single-writer lock: owner token + expiry, release only by owner."""

    def __init__(self, storage: StorageBackend,
                 stream: str = "salesforce-cdc",
                 prefix: str | None = None, ttl_seconds: int = 3600):
        self.storage = storage
        self.key = (f"{(prefix or get_cdc_prefix()).strip('/')}"
                    f"/state/locks/{stream}.json")
        self.ttl = ttl_seconds
        self.owner = uuid.uuid4().hex

    def _payload(self) -> bytes:
        now = time.time()
        return json.dumps({"owner": self.owner, "acquired_at": now,
                           "expires_at": now + self.ttl},
                          sort_keys=True).encode()

    def acquire(self) -> str:
        if self.storage.put_bytes_if_absent(
                self.key, self._payload(), "application/json") is not None:
            return self.owner
        raw = self.storage.get_bytes(self.key)
        if raw is not None:
            held = json.loads(raw)
            if held.get("owner") == self.owner:
                return self.owner
            if float(held.get("expires_at", 0)) > time.time():
                raise LockHeldError(f"lock {self.key} held by another owner")
            version = self.storage.head(self.key)["version"]
            if self.storage.put_bytes_if_match(
                    self.key, self._payload(), version,
                    "application/json") is not None:
                return self.owner
        raise LockHeldError(f"lock {self.key} contended")

    def release(self) -> bool:
        raw = self.storage.get_bytes(self.key)
        if raw is None or json.loads(raw).get("owner") != self.owner:
            return False
        self.storage.delete(self.key)
        return True

    def __enter__(self) -> Self:
        self.acquire()
        return self

    def __exit__(self, *exc) -> None:
        self.release()


# Legacy module-level helpers (Phase 1 callers); delegate to the adapter.
def get_local_object_path(key: str) -> Path:
    return get_local_s3_root() / get_bucket() / key


def put_file(key: str, source_path: Path) -> None:
    get_storage().put_bytes(key, Path(source_path).read_bytes())


def get_text(key: str) -> str | None:
    raw = get_storage().get_bytes(key)
    return raw.decode("utf-8") if raw is not None else None


def put_text(key: str, text: str) -> None:
    get_storage().put_bytes(key, text.encode("utf-8"), "application/json")
