"""Phase 3: DAG structure (stub or real Airflow), Lambda runner, catch-up."""


import pytest

from dags import common
from dags.salesforce_cdc_bootstrap import dag as bootstrap_dag
from dags.salesforce_cdc_daily import HAS_AIRFLOW
from dags.salesforce_cdc_daily import dag as daily_dag
from ingestion.reconciliation import ReconciliationError, reconcile_batch
from ingestion.storage import LocalStorage


def _tasks(dag):
    if HAS_AIRFLOW:
        return {t.task_id: t for t in dag.tasks}
    return {t.task_id: t for t in dag.tasks}


def _downstream(dag, task_id):
    task = _tasks(dag)[task_id]
    if HAS_AIRFLOW:
        return {t.task_id for t in task.downstream_list}
    return set(task.downstream)


def test_daily_dag_structure_and_gate():
    tasks = _tasks(daily_dag)
    assert {"acquire_source_lock", "extract_and_land_s3",
            "reconcile_landing", "dbt_build", "release_lock"} <= set(tasks)
    # Reconciliation gates publication: dbt is downstream of recon only.
    assert "load_raw_local" in _downstream(daily_dag, "reconcile_landing")
    assert "dbt_build" in _downstream(daily_dag, "load_raw_local")
    # Lock release reachable from extract (failure path) and publish.
    assert "release_lock" in _downstream(daily_dag, "extract_and_land_s3")
    release = tasks["release_lock"]
    rule = release.trigger_rule if HAS_AIRFLOW else release.kwargs["trigger_rule"]
    assert str(rule).endswith("all_done")
    kwargs = daily_dag.kwargs if not HAS_AIRFLOW else {}
    if kwargs:
        assert kwargs["catchup"] is True
        assert kwargs["max_active_runs"] == 1
        assert kwargs["default_args"]["retries"] == 2


def test_bootstrap_dag_manual_only():
    tasks = _tasks(bootstrap_dag)
    assert "start_capture_and_persist_cdc" in tasks
    assert "extract_scoped_snapshot_and_parents" in tasks
    if not HAS_AIRFLOW:
        assert bootstrap_dag.kwargs["schedule"] is None
        assert bootstrap_dag.kwargs["catchup"] is False


def test_reconciliation_gate_blocks_on_mismatch():
    bad = {"object_name": "Contact", "extracted": 3, "landed": 2,
           "unique_event_keys": 2, "checkpoint_before": 0,
           "checkpoint_after": 9}
    with pytest.raises(ReconciliationError):
        reconcile_batch(bad, manifest_event_count=2)
    good = {**bad, "extracted": 2}
    assert reconcile_batch(good, 2)["status"] == "passed"


@pytest.fixture()
def local_env(tmp_path, monkeypatch):
    monkeypatch.setenv("STORAGE_BACKEND", "local")
    monkeypatch.setenv("LOCAL_S3_ROOT", str(tmp_path / "s3root"))
    monkeypatch.setenv("S3_RAW_BUCKET", "bucket")
    monkeypatch.setenv("SIMULATOR_DB_PATH", str(tmp_path / "sim.db"))
    return tmp_path


def test_missed_day_catchup_no_gaps_no_duplicates(local_env):
    # Day 1 runs, day 2 is "missed", then catch-up runs day 2 and day 3.
    r1 = common.run_daily("2026-07-06")
    r2 = common.run_daily("2026-07-07")
    r3 = common.run_daily("2026-07-08")
    total = sum(r["extract"]["total_landed"] for r in (r1, r2, r3))
    generated = sum(r["generated"]["events"] for r in (r1, r2, r3))
    assert total == generated > 0
    # Rerunning a caught-up day lands nothing new.
    assert common.run_daily("2026-07-07")["extract"]["total_landed"] == 0
    storage = LocalStorage(local_env / "s3root" / "bucket")
    manifests = storage.list_keys("salesforce-cdc/manifests/object=")
    assert manifests  # one manifest per object-batch
    recon = storage.list_keys("salesforce-cdc/manifests/run-recon")
    assert len(recon) == 3


def test_lambda_runner_dispatch(local_env):
    from lambda_runner import handler  # loaded via conftest-free path shim
    result = handler({"step": "daily", "logical_date": "2026-07-06"})
    assert result["statusCode"] == 200
    assert result["body"]["extract"]["total_landed"] > 0
    with pytest.raises(ValueError):
        handler({"step": "nope", "logical_date": "2026-07-06"})
    with pytest.raises(ValueError):
        handler({"step": "daily"})
