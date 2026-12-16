"""EventBridge Scheduler payload normalization for the Lambda runner.

Scheduler passes <aws.scheduler.scheduled-time> as a full UTC timestamp
(e.g. 2026-12-16T02:00:00Z), not a date. The runner must normalize it to
the logical date; MWAA's {{ ds }} date-only payload must keep working.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location(
    "lambda_runner_eb", ROOT / "lambda" / "runner.py")
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


def test_date_only_unchanged():
    event = {"step": "daily", "logical_date": "2026-07-06"}
    runner._normalize_logical_date(event)
    assert event["logical_date"] == "2026-07-06"


def test_scheduled_time_timestamp_normalized():
    event = {"step": "daily", "logical_date": "2026-12-16T02:00:00Z"}
    runner._normalize_logical_date(event)
    assert event["logical_date"] == "2026-12-16"


def test_scheduled_time_field_accepted():
    event = {"step": "daily", "scheduled_time": "2026-12-16T02:00:00Z"}
    runner._normalize_logical_date(event)
    assert event["logical_date"] == "2026-12-16"


def test_invalid_date_rejected():
    event = {"step": "daily", "logical_date": "2026-13-40T02:00:00Z"}
    with pytest.raises(ValueError):
        runner._normalize_logical_date(event)


def test_timestamp_with_fractional_seconds_and_z():
    event = {"step": "daily", "logical_date": "2026-12-16T02:00:00.123Z"}
    runner._normalize_logical_date(event)
    assert event["logical_date"] == "2026-12-16"


def test_timestamp_with_utc_offset():
    event = {"step": "daily", "logical_date": "2026-12-16T13:00:00+11:00"}
    runner._normalize_logical_date(event)
    assert event["logical_date"] == "2026-12-16"


def test_invalid_time_rejected():
    event = {"step": "daily", "logical_date": "2026-12-16T25:00:00Z"}
    with pytest.raises(ValueError):
        runner._normalize_logical_date(event)


def test_missing_date_left_missing():
    event = {"step": "daily"}
    runner._normalize_logical_date(event)
    assert "logical_date" not in event
