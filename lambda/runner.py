"""Lambda runner: executes pipeline steps invoked by MWAA Serverless.

Networking / lowest-cost design (architecture §7): MWAA Serverless tasks
have no internet and must NOT sit behind a NAT gateway (~US$43/month in
Sydney). They do AWS-internal orchestration only and invoke this Lambda,
which runs outside any VPC: it reaches S3 over the AWS network and, in
Phase 4/5, Salesforce/Snowflake over the public internet at no extra
networking cost. No NAT, no provisioned MWAA, no always-on compute.

Event payload:
  {"step": "simulate"|"extract"|"bootstrap"|"daily"|"dbt"|"reconcile",
   "logical_date": "YYYY-MM-DD", ...}
EventBridge Scheduler cannot template a date-only value; it can pass
``<aws.scheduler.scheduled-time>`` (e.g. ``2026-12-16T02:00:00Z``) as
``logical_date`` or ``scheduled_time``. The handler normalizes a full
UTC timestamp to its date, so a 02:00 UTC schedule runs that UTC date
(13:00 Sydney the same calendar day). MWAA's ``{{ ds }}`` date-only
payload is unchanged.
Returns JSON-serializable recon evidence; raises on failure so the
invoking Airflow task fails and retries per DAG policy.
"""

from __future__ import annotations

import json
import os
import sys
from contextlib import contextmanager
from datetime import date, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def _steps():
    from dags import common

    return {
        "simulate": lambda e: common.generate_cdc(e["logical_date"]),
        "prepare": lambda e: common.prepare_source_state(e["logical_date"]),
        "extract": lambda e: common.extract_and_land(e["logical_date"]),
        "bootstrap": lambda e: common.validate_bootstrap(
            common.extract_snapshot(e["logical_date"])),
        "daily": lambda e: common.run_daily(e["logical_date"]),
        "dbt": lambda e: common.run_dbt(e.get("target", "local")),
    }


STATE_STEPS = {"simulate", "prepare", "extract", "bootstrap", "daily"}


def _state_key() -> str:
    from ingestion.config import get_cdc_prefix

    return f"{get_cdc_prefix()}/state/simulator/simulator.db"


@contextmanager
def _simulator_state(step: str):
    """Persist simulator SQLite state in S3 across Lambda invocations.

    Lambda /tmp is ephemeral, so when STORAGE_BACKEND=s3 the state DB is
    downloaded from ``<prefix>/state/simulator/simulator.db`` before the
    step (if it exists) and uploaded back only after the step succeeds,
    via conditional put (IfMatch on the downloaded version, IfNoneMatch
    on first creation). A failed step never overwrites stored state; a
    concurrent writer makes the upload fail loudly instead of clobbering.
    Local backend is unchanged (file already persists on disk).
    """
    from ingestion.config import get_storage_backend

    if step not in STATE_STEPS or get_storage_backend() != "s3":
        yield
        return
    from ingestion.storage import StaleWriterError, get_storage

    storage = get_storage()
    key = _state_key()
    db_path = Path(os.getenv("SIMULATOR_DB_PATH", "/tmp/simulator.db"))
    os.environ["SIMULATOR_DB_PATH"] = str(db_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    for suffix in ("", "-wal", "-shm", "-journal"):
        Path(str(db_path) + suffix).unlink(missing_ok=True)
    head = storage.head(key)
    version = head["version"] if head else None
    if head is not None:
        data = storage.get_bytes(key)
        if data is None:
            raise StaleWriterError(f"simulator state {key} vanished")
        db_path.write_bytes(data)
    yield  # step runs; exception here skips the upload below
    if not db_path.is_file():
        return
    data = db_path.read_bytes()
    if version is None:
        new_version = storage.put_bytes_if_absent(key, data)
    else:
        new_version = storage.put_bytes_if_match(key, data, version)
    if new_version is None:
        raise StaleWriterError(
            f"simulator state {key} changed concurrently; upload refused")


def _normalize_logical_date(event: dict) -> None:
    """Accept YYYY-MM-DD or a full UTC timestamp; store YYYY-MM-DD."""
    raw = event.get("logical_date") or event.get("scheduled_time")
    if not raw:
        return
    text = str(raw).strip()
    try:
        parsed = date.fromisoformat(text)
    except ValueError:
        # Full timestamp, e.g. EventBridge <aws.scheduler.scheduled-time>
        # "2026-12-16T02:00:00Z". date.fromisoformat rejects the time
        # part (and trailing Z), so parse as datetime and take its date
        # as written (scheduled-time is UTC; 02:00Z is 13:00 Sydney the
        # same calendar day). Invalid dates/times still raise.
        iso = text[:-1] + "+00:00" if text[-1:] in ("Z", "z") else text
        parsed = datetime.fromisoformat(iso).date()
    event["logical_date"] = parsed.isoformat()


def handler(event, context=None):
    event = dict(event or {})
    step = event.get("step")
    steps = _steps()
    if step not in steps:
        raise ValueError(f"unknown step {step!r}; expected {sorted(steps)}")
    _normalize_logical_date(event)
    if step != "dbt" and not event.get("logical_date"):
        raise ValueError("logical_date (YYYY-MM-DD) is required")
    with _simulator_state(step):
        result = steps[step](event)
    return {"statusCode": 200, "step": step,
            "body": json.loads(json.dumps(result, default=str))}


if __name__ == "__main__":  # local smoke: python lambda/runner.py daily 2026-07-06
    print(json.dumps(handler({"step": sys.argv[1],
                              "logical_date": sys.argv[2]}),
                     indent=2, default=str))
