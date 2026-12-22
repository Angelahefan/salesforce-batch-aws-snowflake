"""DAG XCom wiring: op_kwargs present, common callables pull/fail safe.

Regression tests for review item 10: reconcile/validate/publish/release
previously received no arguments under Airflow (TypeError / lock left
to TTL). Structure assertions run against the import-safe stub; the
callable tests use a fake task instance, no Airflow install needed.
"""

import pytest

from dags import common
from dags.salesforce_cdc_bootstrap import dag as bootstrap_dag
from dags.salesforce_cdc_daily import HAS_AIRFLOW
from dags.salesforce_cdc_daily import dag as daily_dag


def _op_kwargs(dag, task_id):
    task = {t.task_id: t for t in dag.tasks}[task_id]
    return task.op_kwargs if HAS_AIRFLOW else task.kwargs["op_kwargs"]


def test_daily_dag_passes_xcom_op_kwargs():
    assert "extract_and_land_s3" in _op_kwargs(
        daily_dag, "reconcile_landing")["extract_result"]
    publish = _op_kwargs(daily_dag, "publish_reconciliation")
    assert publish["logical_date"] == "{{ ds }}"
    assert "reconcile_landing" in publish["recon"]
    assert "acquire_source_lock" in _op_kwargs(
        daily_dag, "release_lock")["owner"]


def test_bootstrap_dag_passes_xcom_op_kwargs():
    assert "extract_scoped_snapshot_and_parents" in _op_kwargs(
        bootstrap_dag, "validate_bootstrap")["snapshot"]
    assert "validate_bootstrap" in _op_kwargs(
        bootstrap_dag, "publish_reconciliation")["recon"]
    assert "acquire_source_lock" in _op_kwargs(
        bootstrap_dag, "release_lock")["owner"]


class _FakeTi:
    def __init__(self, values):
        self.values = values

    def xcom_pull(self, task_ids):
        return self.values.get(task_ids)


def test_callables_pull_xcom_and_fail_safe():
    ti = _FakeTi({"extract_scoped_snapshot_and_parents": {
        "total_rows": 3, "snapshot_id": "abc", "closure_count": 1}})
    assert common.validate_bootstrap(ti=ti)["status"] == "passed"
    # No owner anywhere: release is a no-op False, never a guessed owner.
    assert common.release_lock(ti=_FakeTi({})) is False
    # Missing upstream result is a loud failure, not a blind pass.
    with pytest.raises(RuntimeError, match="no extract result"):
        common.reconcile_landing(ti=_FakeTi({}))
    with pytest.raises(RuntimeError, match="no recon result"):
        common.publish_recon("2026-07-06", ti=_FakeTi({}))


def test_load_local_raw_rejects_s3_backend(monkeypatch):
    monkeypatch.setenv("STORAGE_BACKEND", "s3")
    with pytest.raises(RuntimeError, match="STORAGE_BACKEND=local"):
        common.load_local_raw()
