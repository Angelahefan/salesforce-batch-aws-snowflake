"""Phase 1 local e2e: CLI seed/run x2 days + snapshot/extract via demo."""

import json
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _run(args, env):
    result = subprocess.run(
        [sys.executable, *args], cwd=ROOT, env=env,
        capture_output=True, text=True, check=True)
    return json.loads(result.stdout)


def test_cli_two_days_and_demo(tmp_path):
    env = {**os.environ,
           "SIMULATOR_DB_PATH": str(tmp_path / "sim.db"),
           "LOCAL_LANDING_ROOT": str(tmp_path / "landing")}
    seeded = _run(["-m", "salesforce_simulator", "seed",
                   "--as-of", "2026-07-05"], env)
    assert seeded["seeded_entities"] > 0
    day1 = _run(["-m", "salesforce_simulator", "run",
                 "--date", "2026-07-06"], env)
    rerun = _run(["-m", "salesforce_simulator", "run",
                  "--date", "2026-07-06"], env)
    assert rerun["event_keys"] == day1["event_keys"]  # deterministic rerun
    day2 = _run(["-m", "salesforce_simulator", "run",
                 "--date", "2026-07-07"], env)
    assert day2["events"] > 0
    assert not set(day1["event_keys"]) & set(day2["event_keys"])

    demo_env = {**env, "SIMULATOR_DB_PATH": str(tmp_path / "demo.db")}
    demo = _run(["run_local_pipeline.py"], demo_env)
    assert demo["snapshot"]["total_rows"] > 0
    assert demo["snapshot"]["closure_count"] == 1
    assert demo["extract"]["total_extracted"] == demo["buffered_events"]
