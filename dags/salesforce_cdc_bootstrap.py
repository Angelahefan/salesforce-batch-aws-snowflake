"""Bootstrap DAG: salesforce_cdc_bootstrap (manual / one-time, §4.2, §7).

Capture boundary first, then scoped snapshot + relationship closure,
immutable landing + manifest, validation, bootstrap-ready evidence.
Schedule is None: triggered manually once (and on resnapshot recovery).
Import-safe stub when Airflow is not installed; see daily DAG module.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from dags.salesforce_cdc_daily import (
    DAG,
    HAS_AIRFLOW,
    PythonOperator,
    TriggerRule,
)

DAG_KWARGS = {
    "schedule": None,  # manual / one-time
    "start_date": datetime(2026, 7, 5),
    "catchup": False,
    "max_active_runs": 1,
    "default_args": {"owner": "data-engineering", "retries": 1,
                     "retry_delay": timedelta(minutes=5)},
    "tags": ["salesforce", "cdc", "bootstrap"],
}


def build_dag():
    from dags import common

    dag = DAG("salesforce_cdc_bootstrap", **DAG_KWARGS)

    def task(task_id, callable_, **kwargs):
        op = PythonOperator(task_id=task_id, python_callable=callable_, **kwargs)
        if not HAS_AIRFLOW:
            dag.add_task(op)
        return op

    with dag:
        acquire = task("acquire_source_lock", common.acquire_lock)
        capture = task("start_capture_and_persist_cdc",
                       common.capture_boundary,
                       op_kwargs={"logical_date": "{{ ds }}"})
        snapshot = task("extract_scoped_snapshot_and_parents",
                        common.extract_snapshot,
                        op_kwargs={"logical_date": "{{ ds }}"})
        validate = task("validate_bootstrap", common.validate_bootstrap)
        publish = task("publish_reconciliation", common.publish_recon,
                       op_kwargs={"logical_date": "{{ ds }}"})
        release = task("release_lock", common.release_lock,
                       trigger_rule=TriggerRule.ALL_DONE)

        acquire >> capture >> snapshot >> validate >> publish >> release
        snapshot >> release
    return dag


dag = build_dag()
