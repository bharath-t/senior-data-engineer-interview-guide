"""
dag_01_orders_pipeline.py
=========================
Demonstrates:
  - Task dependencies (chain and cross-task)
  - XCom push via return value and explicit push
  - XCom pull via task_instance context
  - Retries + retry_delay
  - Pool usage
  - SLA callback
  - Jinja template access to logical_date / ds
  - Airflow Variables (scalar + JSON) for runtime config without code changes

Airflow Variables used (create in Admin -> Variables, or CLI — both optional
because every Variable.get below passes default_var, so the DAG runs as-is):
  orders_data_lake_bucket   scalar   e.g. "my-data-lake"
  orders_pipeline_config    JSON     e.g. {"min_valid_rows": 1000, "source_db": "orders_rds_prod"}

  docker compose exec scheduler airflow variables set orders_data_lake_bucket my-data-lake
  docker compose exec scheduler airflow variables set orders_pipeline_config \\
    '{"min_valid_rows": 1000, "source_db": "orders_rds_prod"}'

Run in the Airflow UI or:
  airflow dags trigger -e 2026-01-01 01_orders_pipeline
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator


# ---------------------------------------------------------------------------
# SLA miss callback — fires if any task misses its SLA duration
# ---------------------------------------------------------------------------
def on_sla_miss(dag, task_list, blocking_task_list, slas, blocking_tis):
    print(
        f"[SLA MISS] dag={dag.dag_id} | "
        f"missed_tasks={[t.task_id for t in task_list]} | "
        f"blocking={[t.task_id for t in blocking_task_list]}"
    )
    # In production: send to Slack / PagerDuty here


# ---------------------------------------------------------------------------
# Default args — inherited by all tasks unless overridden
# ---------------------------------------------------------------------------
default_args = {
    "owner": "bharath",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,   # 2m, 4m on successive retries
    "max_retry_delay": timedelta(minutes=30),
    "email_on_failure": False,           # set True and add email in production
}


# ---------------------------------------------------------------------------
# Task callables
# ---------------------------------------------------------------------------
def extract_orders(**context):
    """
    Simulates pulling new orders for the data interval date.
    Pushes two XCom values:
      - return value (auto-pushed as key="return_value"): row count
      - explicit push: s3_path
    """
    ds = context["ds"]                          # logical_date as YYYY-MM-DD string
    data_interval_end = context["data_interval_end"]

    # -- Airflow Variables: runtime config held in the metadata DB, editable in
    #    Admin -> Variables without touching DAG code. default_var makes each
    #    read safe even if the Variable was never created.
    bucket = Variable.get("orders_data_lake_bucket", default_var="my-data-lake")
    # JSON variable -> deserialise straight to a dict
    pipeline_cfg = Variable.get(
        "orders_pipeline_config",
        default_var={"min_valid_rows": 1000, "source_db": "orders_rds_prod"},
        deserialize_json=True,
    )

    print(f"Extracting orders for date={ds}, interval_end={data_interval_end}")
    print(f"[config] bucket={bucket} pipeline_cfg={pipeline_cfg}")

    # Simulate extract: 12,000 new orders found
    row_count = 12_000
    s3_path = f"s3://{bucket}/raw/orders/dt={ds}/part-00000.parquet"

    # Explicit XCom push
    context["ti"].xcom_push(key="s3_path", value=s3_path)
    context["ti"].xcom_push(key="source_db", value=pipeline_cfg["source_db"])
    # Carry the validation threshold from config to the validate task
    context["ti"].xcom_push(key="min_valid_rows", value=pipeline_cfg["min_valid_rows"])

    # Return value is auto-pushed as key="return_value"
    return {"row_count": row_count, "ds": ds}


def validate_orders(**context):
    """
    Pulls the row count from extract_orders via XCom.
    Raises ValueError to trigger retries if count is 0.
    """
    ti = context["ti"]

    # Pull the auto-pushed return_value dict
    extract_result = ti.xcom_pull(task_ids="extract_orders", key="return_value")
    row_count = extract_result["row_count"]
    ds = extract_result["ds"]

    # Threshold comes from the orders_pipeline_config Variable (via extract's XCom)
    min_valid_rows = ti.xcom_pull(task_ids="extract_orders", key="min_valid_rows") or 1

    print(f"Validating {row_count} rows for {ds} (min_valid_rows={min_valid_rows})")

    if row_count < min_valid_rows:
        # This will trigger retry (up to 3 times per this task's override)
        raise ValueError(
            f"Only {row_count} rows for {ds} (need >= {min_valid_rows}) — "
            "source data may not be ready yet"
        )

    print(f"Validation passed: {row_count} rows look good")


def transform_orders(**context):
    """
    Pulls s3_path XCom. Simulates a Spark-style transformation.
    Pushes the output path for downstream use.
    """
    ti = context["ti"]
    ds = context["ds"]

    s3_path = ti.xcom_pull(task_ids="extract_orders", key="s3_path")
    source_db = ti.xcom_pull(task_ids="extract_orders", key="source_db")

    print(f"Transforming data from {s3_path} (source: {source_db})")

    output_path = f"s3://my-data-lake/transformed/orders/dt={ds}/part-00000.parquet"
    ti.xcom_push(key="output_path", value=output_path)

    print(f"Transformation complete. Output: {output_path}")


def load_to_redshift(**context):
    """
    Loads transformed data into Redshift.
    Uses a pool (defined in Admin → Pools) to cap concurrent DB loads.
    Reads the output_path XCom from transform_orders.
    """
    ti = context["ti"]
    ds = context["ds"]

    output_path = ti.xcom_pull(task_ids="transform_orders", key="output_path")
    print(f"Loading {output_path} into Redshift for partition dt={ds}")

    # In production: use RedshiftSQLOperator or psycopg2 via BaseHook.get_connection("redshift_prod")
    print("COPY orders_fact FROM '...' IAM_ROLE '...' FORMAT PARQUET;")
    print(f"Load complete for dt={ds}")


def send_completion_alert(**context):
    """
    Final notification. Pulls counts to include in the message.
    """
    ti = context["ti"]
    extract_result = ti.xcom_pull(task_ids="extract_orders", key="return_value")
    output_path = ti.xcom_pull(task_ids="transform_orders", key="output_path")

    print(
        f"[ALERT] Pipeline complete for {context['ds']}. "
        f"Rows: {extract_result['row_count']}. "
        f"Output: {output_path}"
    )


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------
with DAG(
    dag_id="01_orders_pipeline",
    start_date=datetime(2026, 6, 20),
    schedule="0 6 * * *",          # 6 AM UTC daily
    catchup=False,                  # never backfill by accident
    default_args=default_args,
    max_active_runs=1,              # no concurrent runs of this DAG
    max_active_tasks=5,
    sla_miss_callback=on_sla_miss,
    tags=["finance", "orders", "demo"],
    description="Demo DAG: XCom push/pull, retries, pool, SLA",
) as dag:

    start = EmptyOperator(task_id="start")

    extract = PythonOperator(
        task_id="extract_orders",
        python_callable=extract_orders,
        sla=timedelta(minutes=30),  # task-level SLA: should finish within 30m of logical_date
    )

    validate = PythonOperator(
        task_id="validate_orders",
        python_callable=validate_orders,
        retries=3,                  # override default: 3 retries for validation (data may be late)
        retry_delay=timedelta(minutes=5),
    )

    transform = PythonOperator(
        task_id="transform_orders",
        python_callable=transform_orders,
        sla=timedelta(hours=1),
    )

    load = PythonOperator(
        task_id="load_to_redshift",
        python_callable=load_to_redshift,
        pool="redshift_pool",       # create this pool in Admin → Pools with 5 slots
        pool_slots=1,
        priority_weight=10,         # run before lower-priority tasks if slots are contested
    )

    notify = PythonOperator(
        task_id="send_completion_alert",
        python_callable=send_completion_alert,
    )

    end = EmptyOperator(task_id="end")

    # Task dependency chain
    start >> extract >> validate >> transform >> load >> notify >> end
