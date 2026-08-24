"""
dag_04_dynamic_and_datasets.py
===============================
Demonstrates two Airflow 2.3+ / 2.4+ features on a single, self-contained
file that runs with no external dependencies beyond the local Postgres
connection configured for dag_03.

TWO DAGS IN THIS FILE
---------------------
1. dag_04a_producer
   - A simple daily DAG that "writes" order partition data (just a DB row).
   - Marks the Dataset  "postgres://orders_summary"  as updated on success.
   - Demonstrates: outlets, Dataset declaration.

2. 04b_dynamic_consumer
   - Triggered by the Dataset update from dag_04a  (no cron schedule).
   - Uses dynamic task mapping (.expand) to fan out over a list of regions
     discovered at runtime by get_regions().
   - Uses .partial().expand() to show fixed + variable argument mixing.
   - Demonstrates: schedule=[Dataset(...)], get_regions → expand, reduce step.

HOW TO RUN (local docker-compose stack)
----------------------------------------
# 1. Make sure dag_03 postgres connection exists (one-time setup):
#    docker compose exec scheduler airflow connections add postgres_default \
#      --conn-type postgres --conn-host postgres --conn-port 5432 \
#      --conn-login airflow --conn-password airflow --conn-schema airflow

# 2. Trigger the producer manually (simulates a scheduled run):
#    docker compose exec scheduler airflow dags trigger -e 2026-06-01 04a_orders_producer

# 3. The consumer fires automatically once the Dataset is updated.
#    Watch the Grid view — 04b_dynamic_consumer will start, and the
#    process_region task will fan out into one row per region.

# 4. To observe dynamic mapping in the UI:
#    Go to 04b_dynamic_consumer → Grid → click process_region.
#    You will see sub-rows for map_index 0, 1, 2 (one per region).

WHAT TO OBSERVE
---------------
- Dataset trigger: dag_04b fires without a cron schedule, triggered by
  dag_04a's outlet.
- Dynamic mapping: process_region shows N mapped instances in the Grid.
- .partial(): env and conn_id are fixed across all mapped instances;
  only region varies.
- Reduce step: summarise_results receives a list of all mapped return values.
- XComs: Admin → XComs shows individual XCom rows with map_index column.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG, Dataset
from airflow.decorators import dag, task
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

# ---------------------------------------------------------------------------
# Shared Dataset declaration
# The URI is just a logical identifier — Airflow does not read/write S3 here.
# We use a postgres:// URI to signal "this is order summary data in Postgres".
# ---------------------------------------------------------------------------
ORDERS_SUMMARY_DATASET = Dataset("postgres://orders_summary")


# ===========================================================================
# DAG 1: Producer
# ===========================================================================
with DAG(
    dag_id="04a_orders_producer",
    description="dag_04a — writes order summary and marks Dataset as updated",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["dag04", "producer", "dataset"],
) as producer_dag:

    def _create_summary_table(**context) -> None:
        """Ensure the demo summary table exists. Idempotent (CREATE IF NOT EXISTS)."""
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        hook = PostgresHook(postgres_conn_id="postgres_default")
        hook.run("""
            CREATE TABLE IF NOT EXISTS orders_summary (
                dt          DATE NOT NULL,
                region      VARCHAR(50) NOT NULL,
                order_count INTEGER NOT NULL DEFAULT 0,
                created_at  TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
                PRIMARY KEY (dt, region)
            )
        """)

    def _write_orders_summary(**context) -> dict:
        """
        Simulate writing aggregated order counts per region for logical_date.
        Uses DELETE + INSERT for idempotency — safe to re-run.
        """
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        ds = context["ds"]  # logical_date as YYYY-MM-DD string
        hook = PostgresHook(postgres_conn_id="postgres_default")

        # Idempotent write: delete partition, then insert
        hook.run("DELETE FROM orders_summary WHERE dt = %s", parameters=[ds])

        rows = [
            (ds, "us-east-1", 1200),
            (ds, "eu-west-1", 850),
            (ds, "ap-south-1", 430),
        ]
        # insert_rows() does executemany over the list. Do NOT pass a list of
        # tuples to hook.run(..., parameters=rows) — run() executes ONE statement
        # with ONE parameter set, so each %s would receive a whole tuple and
        # Postgres errors with "column dt is of type date but expression is of type record".
        hook.insert_rows(
            table="orders_summary",
            rows=rows,
            target_fields=["dt", "region", "order_count"],
        )
        total = sum(r[2] for r in rows)
        print(f"Written {len(rows)} region rows for {ds}, total orders: {total}")
        return {"ds": ds, "region_count": len(rows), "total_orders": total}

    create_table = PythonOperator(
        task_id="create_summary_table",
        python_callable=_create_summary_table,
    )

    write_summary = PythonOperator(
        task_id="write_orders_summary",
        python_callable=_write_orders_summary,
        # outlets marks the Dataset as updated when this task succeeds.
        # This is what triggers 04b_dynamic_consumer.
        outlets=[ORDERS_SUMMARY_DATASET],
    )

    create_table >> write_summary


# ===========================================================================
# DAG 2: Consumer with dynamic task mapping
# ===========================================================================
@dag(
    dag_id="04b_dynamic_consumer",
    description="dag_04b — Dataset-triggered, dynamic task mapping demo",
    start_date=datetime(2026, 1, 1),
    # schedule=[Dataset(...)] means: run whenever all listed Datasets are updated.
    # No cron interval — this DAG is purely data-driven.
    schedule=[ORDERS_SUMMARY_DATASET],
    catchup=False,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["dag04", "consumer", "dataset", "dynamic-mapping"],
)
def dag_04b_dynamic_consumer():
    """
    Dynamic Task Mapping demo.

    Task graph:
        start
          └─► get_regions        → discovers regions from DB at runtime
                └─► process_region  (expanded: one instance per region)
                      └─► summarise_results  (reduce: receives list of all results)
                            └─► end
    """

    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    @task
    def get_regions(**context) -> list[str]:
        """
        Query distinct regions written by the producer for this logical_date.
        Returns a list — Airflow fans out process_region over this list.
        """
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        ds = context["ds"]
        hook = PostgresHook(postgres_conn_id="postgres_default")
        rows = hook.get_records(
            "SELECT DISTINCT region FROM orders_summary WHERE dt = %s ORDER BY region",
            parameters=[ds],
        )
        regions = [row[0] for row in rows]
        print(f"Found {len(regions)} regions for {ds}: {regions}")

        # Fall back to a static list if table is empty (e.g. first run without producer)
        if not regions:
            regions = ["ap-south-1", "eu-west-1", "us-east-1"]
            print("Table empty — using static fallback list for demo purposes")

        return regions

    @task
    def process_region(region: str, env: str, conn_id: str, **context) -> dict:
        """
        Process one region's order summary.  This task is mapped — one
        instance per element in the list returned by get_regions().

        `env` and `conn_id` are fixed (passed via .partial()).
        `region` varies per mapped instance.

        map_index (0, 1, 2...) is the zero-based position in the list.
        """
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        ds = context["ds"]
        map_index = context["task_instance"].map_index
        print(f"[map_index={map_index}] Processing region={region} env={env} ds={ds}")

        hook = PostgresHook(postgres_conn_id=conn_id)
        row = hook.get_first(
            "SELECT order_count FROM orders_summary WHERE dt = %s AND region = %s",
            parameters=[ds, region],
        )
        count = row[0] if row else 0
        print(f"[map_index={map_index}] region={region}: {count} orders")

        # Simulate a small transformation
        result = {
            "region": region,
            "order_count": count,
            "map_index": map_index,
            "processed_at": ds,
        }
        return result  # auto-pushed to XCom with map_index recorded

    @task
    def summarise_results(region_results: list[dict], **context) -> dict:
        """
        Reduce step: receives the full list of results from all mapped instances.
        Airflow waits for all mapped process_region tasks to succeed before
        calling this task.
        """
        ds = context["ds"]
        total_orders = sum(r["order_count"] for r in region_results)
        regions_processed = [r["region"] for r in region_results]
        print(
            f"Summary for {ds}: {len(region_results)} regions processed, "
            f"{total_orders} total orders. Regions: {regions_processed}"
        )
        return {
            "ds": ds,
            "regions": regions_processed,
            "total_orders": total_orders,
        }

    # ------------------------------------------------------------------
    # Wire the DAG
    # ------------------------------------------------------------------
    regions = get_regions()

    # .partial() supplies fixed arguments (same for every mapped instance).
    # .expand() supplies the argument that varies (one value per instance).
    processed = process_region.partial(
        env="prod",
        conn_id="postgres_default",
    ).expand(region=regions)

    summary = summarise_results(processed)

    start >> regions >> processed >> summary >> end


# Instantiate the consumer DAG (required for @dag-decorated DAGs)
dag_04b_dynamic_consumer()
