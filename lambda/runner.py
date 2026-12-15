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
Returns JSON-serializable recon evidence; raises on failure so the
invoking Airflow task fails and retries per DAG policy.
"""

from __future__ import annotations

import json
import sys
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


def handler(event, context=None):
    event = event or {}
    step = event.get("step")
    steps = _steps()
    if step not in steps:
        raise ValueError(f"unknown step {step!r}; expected {sorted(steps)}")
    if step != "dbt" and not event.get("logical_date"):
        raise ValueError("logical_date (YYYY-MM-DD) is required")
    result = steps[step](event)
    return {"statusCode": 200, "step": step,
            "body": json.loads(json.dumps(result, default=str))}


if __name__ == "__main__":  # local smoke: python lambda/runner.py daily 2026-07-06
    print(json.dumps(handler({"step": sys.argv[1],
                              "logical_date": sys.argv[2]}),
                     indent=2, default=str))
