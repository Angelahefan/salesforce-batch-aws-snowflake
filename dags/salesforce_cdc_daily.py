"""Daily DAG: salesforce_cdc_daily (architecture §7).

Import-safe: with Airflow installed this builds a real DAG; without it,
a recording stub captures task ids/dependencies so unit tests can assert
structure (lock release on failure, reconciliation gate, catchup policy)
in CI without the heavy Airflow install. MWAA Serverless compatibility
of every operator used must be verified in-account before deployment
(docs/mwaa-serverless.md) — locally only PythonOperator is used, and the
cloud form invokes the Lambda runner instead of running code in-task.
"""

from __future__ import annotations

from datetime import datetime, timedelta

try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
    from airflow.utils.trigger_rule import TriggerRule

    HAS_AIRFLOW = True
except ImportError:  # local/CI structure tests
    HAS_AIRFLOW = False

    class _StubTask:
        def __init__(self, task_id, **kwargs):
            self.task_id = task_id
            self.kwargs = kwargs
            self.downstream = []

        def __rshift__(self, other):
            if isinstance(other, list):
                for task in other:
                    self.downstream.append(task.task_id)
                return other
            self.downstream.append(other.task_id)
            return other

    class PythonOperator(_StubTask):  # type: ignore[no-redef]
        pass

    class TriggerRule:  # type: ignore[no-redef]
        ALL_DONE = "all_done"
        ALL_SUCCESS = "all_success"

    class DAG:  # type: ignore[no-redef]
        def __init__(self, dag_id, **kwargs):
            self.dag_id = dag_id
            self.kwargs = kwargs
            self.tasks = []

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def add_task(self, task):
            self.tasks.append(task)


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "depends_on_past": False,
}

# catchup=True + max_active_runs=1: missed days replay in logical-date
# order, one writer at a time; simulator determinism + extract
# checkpoints make catch-up exact (no gaps, no duplicate event_keys).
DAG_KWARGS = {
    "schedule": "0 2 * * *",  # daily 02:00 UTC
    "start_date": datetime(2026, 7, 6),
    "catchup": True,
    "max_active_runs": 1,
    "default_args": DEFAULT_ARGS,
    "tags": ["salesforce", "cdc"],
    # XCom pulls in op_kwargs must render as native dict/str, not text.
    "render_template_as_native_obj": True,
}


def build_dag():
    from dags import common

    dag = DAG("salesforce_cdc_daily", **DAG_KWARGS)

    def task(task_id, callable_, **kwargs):
        op = PythonOperator(task_id=task_id, python_callable=callable_, **kwargs)
        if not HAS_AIRFLOW:
            dag.add_task(op)
        return op

    with dag:
        acquire = task("acquire_source_lock", common.acquire_lock)
        prepare = task("prepare_source_state", common.prepare_source_state,
                       op_kwargs={"logical_date": "{{ ds }}"})
        generate = task("generate_or_subscribe_cdc", common.generate_cdc,
                        op_kwargs={"logical_date": "{{ ds }}"})
        extract = task("extract_and_land_s3", common.extract_and_land,
                       op_kwargs={"logical_date": "{{ ds }}"})
        # Gate: raises on mismatch; downstream uses all_success, so a
        # failed reconciliation blocks dbt/publication.
        recon = task("reconcile_landing", common.reconcile_landing,
                     op_kwargs={"extract_result":
                                "{{ ti.xcom_pull("
                                 "task_ids='extract_and_land_s3') }}"})
        load = task("load_raw_local", common.load_local_raw)
        dbt = task("dbt_build", common.run_dbt)
        publish = task("publish_reconciliation", common.publish_recon,
                       op_kwargs={"logical_date": "{{ ds }}",
                                  "recon": "{{ ti.xcom_pull("
                                   "task_ids='reconcile_landing') }}"})
        # Lock releases even when upstream fails.
        release = task("release_lock", common.release_lock,
                       op_kwargs={"owner":
                                  "{{ ti.xcom_pull(task_ids='acquire_source_lock') }}"},
                       trigger_rule=TriggerRule.ALL_DONE)

        acquire >> prepare >> generate >> extract >> recon
        recon >> load >> dbt >> publish >> release
        extract >> release  # release reachable on extract failure too
    return dag


dag = build_dag()
