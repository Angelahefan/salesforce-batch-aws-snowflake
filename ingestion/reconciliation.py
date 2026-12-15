"""Reconciliation gate (architecture §5.2 step 6, §11).

Compares extracted vs landed vs manifest counts. The Airflow daily DAG
runs this as a gate task: failure raises, and downstream publication
(dbt build / publish) is blocked by task dependencies.
"""

from __future__ import annotations

from typing import Any


class ReconciliationError(RuntimeError):
    pass


def reconcile_batch(extract_result: dict[str, Any],
                    manifest_event_count: int | None = None) -> dict[str, Any]:
    problems = []
    if extract_result["extracted"] != extract_result["landed"]:
        problems.append(
            f"extracted {extract_result['extracted']} != "
            f"landed {extract_result['landed']}")
    unique = extract_result.get("unique_event_keys")
    if unique is not None and unique != extract_result["landed"]:
        problems.append(f"unique_event_keys {unique} != landed "
                        f"{extract_result['landed']} (duplicates in batch)")
    if (manifest_event_count is not None
            and manifest_event_count != extract_result["landed"]):
        problems.append(f"manifest count {manifest_event_count} != landed "
                        f"{extract_result['landed']}")
    if extract_result["checkpoint_after"] < extract_result["checkpoint_before"]:
        problems.append("checkpoint moved backwards")
    if problems:
        raise ReconciliationError(
            f"{extract_result.get('object_name')}: " + "; ".join(problems))
    return {"object_name": extract_result.get("object_name"),
            "status": "passed", "rows": extract_result["landed"]}


def reconcile(results: list[dict[str, Any]]) -> dict[str, Any]:
    """Legacy shape kept for Phase 1 callers: [{'rows': n}, ...]."""
    failed = [r for r in results if r.get("rows", 0) < 0]
    if failed:
        raise ReconciliationError(f"CDC reconciliation failed: {failed}")
    return {"status": "passed", "objects": len(results),
            "rows": sum(r["rows"] for r in results)}
