"""
dag_03_hooks_and_operators.py
==============================
Demonstrates:
  - PythonOperator + TaskFlow @task side by side (same logical work, two styles)
  - PostgresHook (via custom PostgresQueryHook) reading from the local Postgres
  - Custom AuditCountOperator (subclass of BaseOperator, template_fields, returns XCom)
  - BranchPythonOperator with trigger rules on the join task
  - TaskGroups for logical/visual grouping

Connection required (add once, reuse forever):
  conn_id:   postgres_default
  conn_type: Postgres
  host:      postgres    (docker-compose service name; use 'localhost' outside Docker)
  port:      5432
  login:     airflow
  password:  airflow
  schema:    airflow

Add via CLI:
  docker compose exec scheduler airflow connections add postgres_default \\
    --conn-type postgres \\
    --conn-host postgres \\
    --conn-port 5432 \\
    --conn-login airflow \\
    --conn-password airflow \\
    --conn-schema airflow

Trigger:
  docker compose exec scheduler airflow dags trigger -e 2026-01-15 03_hooks_and_operators_demo
"""

from __future__ import annotations

import random
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.task_group import TaskGroup

# ---------------------------------------------------------------------------
# Default args
# ---------------------------------------------------------------------------
default_args = {
    "owner": "bharath",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


# ===========================================================================
# Section A: PythonOperator (classic style) vs @task (TaskFlow)
#
# Both produce identical runtime behaviour. The TaskFlow version wires XCom
# implicitly; the classic version does it explicitly.
# ===========================================================================

# -- Classic PythonOperator callables ----------------------------------------

def classic_extract(**context) -> dict:
    """
    Classic-style callable used in a PythonOperator.
    Return value is auto-pushed to XCom as key='return_value'.
    """
    ds = context["ds"]
    row_count = random.randint(1000, 5000)
    s3_path = f"s3://my-data-lake/raw/orders/dt={ds}/part-00000.parquet"
    print(f"[Classic extract] ds={ds} rows={row_count} path={s3_path}")
    return {"row_count": row_count, "s3_path": s3_path}


def classic_summarise(**context) -> str:
    """
    Classic-style callable: pulls XCom manually from extract step.
    """
    ti = context["ti"]
    data = ti.xcom_pull(task_ids="classic_group.classic_extract", key="return_value")
    summary = f"Processed {data['row_count']} rows from {data['s3_path']}"
    print(f"[Classic summarise] {summary}")
    return summary


# ===========================================================================
# Section B: Branching logic + trigger rules
# ===========================================================================

def decide_load_path(**context) -> str:
    """
    Branch based on row count XCom from the @task extract path.
    - High volume (>=3000): take the fast bulk-load path.
    - Low volume (<3000):  take the slower upsert path.
    """
    ti = context["ti"]
    # Pull from the TaskFlow @task — task_id is the function name
    data = ti.xcom_pull(task_ids="taskflow_group.taskflow_extract", key="return_value")
    if data is None:
        # Fallback: could not find TaskFlow XCom (e.g. branch A ran instead)
        return "load_group.bulk_load"
    row_count = data["row_count"]
    print(f"[branch] row_count={row_count} → {'bulk' if row_count >= 3000 else 'upsert'}")
    return "load_group.bulk_load" if row_count >= 3000 else "load_group.upsert_load"


def bulk_load_fn(**context) -> str:
    ds = context["ds"]
    print(f"[bulk_load] COPY into orders_fact for dt={ds}")
    return f"bulk_load_done:{ds}"


def upsert_load_fn(**context) -> str:
    ds = context["ds"]
    print(f"[upsert_load] INSERT ON CONFLICT into orders_fact for dt={ds}")
    return f"upsert_done:{ds}"


def post_load_notify(**context) -> None:
    """
    Join task after branching load. Runs regardless of which branch was taken.
    trigger_rule='none_failed_min_one_success' handles the skipped branch.
    """
    ti = context["ti"]
    bulk_result   = ti.xcom_pull(task_ids="load_group.bulk_load",  key="return_value")
    upsert_result = ti.xcom_pull(task_ids="load_group.upsert_load", key="return_value")
    result = bulk_result or upsert_result or "unknown"
    print(f"[notify] Load complete. Result: {result}")


# ===========================================================================
# Section C: PostgresHook usage directly inside a @task
# ===========================================================================

def setup_demo_table_fn(**context) -> None:
    """
    Creates the 'orders' demo table and inserts synthetic rows for {{ ds }}.
    Uses PostgresHook directly (the core postgres provider version).
    This pattern is identical to using our custom PostgresQueryHook — shown
    here to demonstrate the raw hook for clarity.
    """
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    ds = context["ds"]
    hook = PostgresHook(postgres_conn_id="postgres_default")

    # Idempotent DDL — safe to re-run
    hook.run("""
        CREATE TABLE IF NOT EXISTS orders (
            id  SERIAL PRIMARY KEY,
            dt  DATE    NOT NULL,
            amt NUMERIC NOT NULL
        )
    """)

    # Remove existing rows for this partition (idempotent)
    hook.run("DELETE FROM orders WHERE dt = %s", parameters=[ds])

    # Insert synthetic data
    row_count = random.randint(500, 4000)
    rows = [(ds, round(random.uniform(10, 500), 2)) for _ in range(row_count)]
    hook.insert_rows(table="orders", rows=rows, target_fields=["dt", "amt"])
    print(f"[setup_demo_table] Inserted {row_count} rows for dt={ds}")


# ===========================================================================
# DAG definition
# ===========================================================================
with DAG(
    dag_id="03_hooks_and_operators_demo",
    start_date=datetime(2026, 1, 1),
    schedule="0 8 * * *",
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    tags=["demo", "hooks", "operators", "taskflow", "taskgroups"],
    description="Demo: custom hook/operator, TaskFlow vs classic, branching, TaskGroups",
) as dag:

    start = EmptyOperator(task_id="start")

    # -----------------------------------------------------------------------
    # Step 1: Set up demo data in local Postgres (raw PythonOperator)
    # -----------------------------------------------------------------------
    setup_demo_table = PythonOperator(
        task_id="setup_demo_table",
        python_callable=setup_demo_table_fn,
    )

    # -----------------------------------------------------------------------
    # TaskGroup A: Classic PythonOperator style
    # task IDs: classic_group.classic_extract, classic_group.classic_summarise
    # -----------------------------------------------------------------------
    with TaskGroup(group_id="classic_group", tooltip="Classic PythonOperator style") as classic_group:

        classic_extract_task = PythonOperator(
            task_id="classic_extract",
            python_callable=classic_extract,
        )

        classic_summarise_task = PythonOperator(
            task_id="classic_summarise",
            python_callable=classic_summarise,
        )

        classic_extract_task >> classic_summarise_task

    # -----------------------------------------------------------------------
    # TaskGroup B: TaskFlow @task style
    # task IDs: taskflow_group.taskflow_extract, taskflow_group.taskflow_summarise
    # -----------------------------------------------------------------------
    with TaskGroup(group_id="taskflow_group", tooltip="TaskFlow @task style") as taskflow_group:

        @task(task_id="taskflow_extract")
        def taskflow_extract(**context) -> dict:
            """
            TaskFlow version of the same extract logic.
            Return value is implicitly pushed to XCom — no ti.xcom_push needed.
            """
            ds = context["ds"]
            row_count = random.randint(1000, 5000)
            s3_path = f"s3://my-data-lake/raw/orders/dt={ds}/part-00000.parquet"
            print(f"[TaskFlow extract] ds={ds} rows={row_count} path={s3_path}")
            return {"row_count": row_count, "s3_path": s3_path}

        @task(task_id="taskflow_summarise")
        def taskflow_summarise(data: dict) -> str:
            """
            TaskFlow version: data arrives as a function argument — no xcom_pull.
            Airflow resolved the XCom push from taskflow_extract automatically.
            """
            summary = f"Processed {data['row_count']} rows from {data['s3_path']}"
            print(f"[TaskFlow summarise] {summary}")
            return summary

        # XCom wiring is implicit: returning raw from taskflow_extract and passing
        # it to taskflow_summarise registers the dependency AND the XCom pull.
        raw = taskflow_extract()
        taskflow_summarise(raw)

    # -----------------------------------------------------------------------
    # Custom AuditCountOperator (subclass of BaseOperator)
    # Counts rows in the 'orders' table for the current partition using
    # PostgresQueryHook. partition_date uses {{ ds }} Jinja template.
    # Returns row count → auto-pushed to XCom key='return_value'.
    # -----------------------------------------------------------------------
    # Airflow puts /opt/airflow/plugins on sys.path, so `operators` is a
    # top-level package here — NOT `plugins.operators` (that dir is not a package).
    from operators.audit_count_operator import AuditCountOperator

    audit_orders = AuditCountOperator(
        task_id="audit_orders",
        table="orders",
        partition_date="{{ ds }}",  # template_fields renders this at runtime
        min_rows=0,                 # set to 0 so demo never hard-fails on count
        postgres_conn_id="postgres_default",
    )

    # -----------------------------------------------------------------------
    # BranchPythonOperator — decides load path based on XCom row count
    # -----------------------------------------------------------------------
    branch = BranchPythonOperator(
        task_id="decide_load_path",
        python_callable=decide_load_path,
    )

    # -----------------------------------------------------------------------
    # TaskGroup C: Load paths (only one runs per DAG Run)
    # task IDs: load_group.bulk_load, load_group.upsert_load
    # -----------------------------------------------------------------------
    with TaskGroup(group_id="load_group", tooltip="Load path (branched)") as load_group:

        bulk_load = PythonOperator(
            task_id="bulk_load",
            python_callable=bulk_load_fn,
        )

        upsert_load = PythonOperator(
            task_id="upsert_load",
            python_callable=upsert_load_fn,
        )

    # -----------------------------------------------------------------------
    # Join task — runs after whichever load branch executed.
    # trigger_rule='none_failed_min_one_success':
    #   - allows this task to run even though one branch was skipped
    #   - still fails if the chosen branch failed
    # -----------------------------------------------------------------------
    notify = PythonOperator(
        task_id="post_load_notify",
        python_callable=post_load_notify,
        trigger_rule="none_failed_min_one_success",
    )

    end = EmptyOperator(task_id="end")

    # -----------------------------------------------------------------------
    # Wire everything together
    # -----------------------------------------------------------------------
    #
    # start
    #   └─► setup_demo_table
    #         ├─► classic_group   (PythonOperator style)
    #         ├─► taskflow_group  (TaskFlow @task style)
    #         └─► audit_orders    (custom AuditCountOperator)
    #               └─► branch
    #                     ├─► load_group.bulk_load
    #                     └─► load_group.upsert_load
    #                           └─► notify → end

    start >> setup_demo_table

    # Both extract groups run in parallel after setup
    setup_demo_table >> [classic_group, taskflow_group]

    # Audit runs after setup (needs the orders table to exist)
    setup_demo_table >> audit_orders >> branch

    # Branch feeds both load paths
    branch >> [bulk_load, upsert_load]

    # Join: trigger_rule handles skipped branch
    [bulk_load, upsert_load] >> notify >> end
