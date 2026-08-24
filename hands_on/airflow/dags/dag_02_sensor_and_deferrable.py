"""
dag_02_sensor_and_deferrable.py
================================
Demonstrates:
  - Classic FileSensor in reschedule mode (releases worker slot between polls)
  - A hand-rolled deferrable operator with a custom Trigger
  - Cross-DAG XCom pull (reading from dag_01 to show the pattern)
  - Branching with BranchPythonOperator
  - DAG-level params (typed, with UI form) + dag_run.conf overrides

The deferrable section uses a pure-Python TimeDelta trigger for local dev
(no S3 credentials needed). The comments show the real S3KeySensorAsync
equivalent for production.

Requires Airflow 2.4+ with Triggerer running.

Connection required (for the FileSensor path — add once, reuse forever):
  The FileSensor uses fs_conn_id="fs_default" by default. That connection is
  NOT created automatically, so the sensor path fails with
  "The conn_id `fs_default` isn't defined" until you add it:

    docker compose exec scheduler airflow connections add fs_default \\
      --conn-type fs --conn-extra '{"path": "/"}'

  (Re-add after `docker compose down -v`, which wipes the metadata DB.)

Params vs conf (both shown in choose_branch):
  - `params` = the DAG's declared inputs with defaults, types, and validation.
    This DAG declares one param (`target_date`), so the ▶ button in the UI
    renders a proper trigger form with a date picker (instead of firing instantly).
  - `dag_run.conf` = the JSON actually supplied for one run (UI form / CLI
    --conf / REST body). With the default core.dag_run_conf_overrides_params=True,
    conf values are merged over the param defaults, so context["params"] already
    reflects them. choose_branch reads context["dag_run"].conf directly too, to
    show the raw payload alongside the resolved params.

Trigger with a custom date:
  UI:  ▶ → pick a date in the form (even -> deferrable, odd -> sensor)
  CLI: airflow dags trigger 02_sensor_and_deferrable_demo \\
         --conf '{"target_date": "2026-01-15"}'
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from typing import Any, AsyncIterator

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.filesystem import FileSensor
from airflow.triggers.base import BaseTrigger, TriggerEvent
from airflow.models.baseoperator import BaseOperator
from airflow.models.param import Param
from airflow.utils.context import Context


# ---------------------------------------------------------------------------
# Custom Trigger — waits N seconds asynchronously (simulates waiting for data)
# In production this would be: S3KeyTrigger, HttpTrigger, etc.
# ---------------------------------------------------------------------------
class WaitSecondsAsyncTrigger(BaseTrigger):
    """
    Waits `wait_seconds` seconds asynchronously inside the Triggerer process.
    Worker slot is freed while waiting.
    """

    def __init__(self, wait_seconds: int, task_id: str):
        super().__init__()
        self.wait_seconds = wait_seconds
        self.task_id = task_id

    def serialize(self) -> tuple[str, dict[str, Any]]:
        # Must be JSON-serializable — stored in metadata DB so Triggerer can
        # reconstruct after a crash/restart.
        # Classpath must be importable from the Triggerer's sys.path. DAGS_FOLDER
        # (/opt/airflow/dags) is on the path, so this module is top-level
        # `dag_02_sensor_and_deferrable` — NOT `dags.dag_02_...` (there is no
        # `dags` package; that raises ModuleNotFoundError: No module named 'dags').
        return (
            "dag_02_sensor_and_deferrable.WaitSecondsAsyncTrigger",
            {"wait_seconds": self.wait_seconds, "task_id": self.task_id},
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        """
        Coroutine running in Triggerer's asyncio event loop.
        Yields a TriggerEvent when the condition is met.
        """
        print(f"[Trigger] Waiting {self.wait_seconds}s for task {self.task_id}")
        await asyncio.sleep(self.wait_seconds)
        yield TriggerEvent({"status": "ready", "task_id": self.task_id})


# ---------------------------------------------------------------------------
# Custom Deferrable Operator
# ---------------------------------------------------------------------------
class WaitThenPrintOperator(BaseOperator):
    """
    Defers immediately into WaitSecondsAsyncTrigger.
    Worker slot is freed during the wait.
    Resumes in execute_complete() when the Trigger fires.

    Production equivalent: use S3KeySensorAsync, HttpSensorAsync, etc.
    from apache-airflow-providers-*.
    """

    def __init__(self, wait_seconds: int = 5, message: str = "done", **kwargs):
        super().__init__(**kwargs)
        self.wait_seconds = wait_seconds
        self.message = message

    def execute(self, context: Context) -> None:
        """
        Called on first execution. Defers immediately.
        self.defer() raises a special exception that Airflow catches —
        sets task state to 'deferred' and registers the trigger with Triggerer.
        """
        self.log.info(
            "Deferring for %d seconds. Worker slot will be FREED.",
            self.wait_seconds,
        )
        self.defer(
            trigger=WaitSecondsAsyncTrigger(
                wait_seconds=self.wait_seconds,
                task_id=self.task_id,
            ),
            method_name="execute_complete",   # called when trigger fires
        )

    def execute_complete(self, context: Context, event: dict[str, Any]) -> str:
        """
        Called after Triggerer fires the event.
        Runs on a worker (a new worker slot is acquired at this point).
        """
        self.log.info("Trigger event received: %s", event)
        self.log.info("Resuming task. Message: %s", self.message)

        if event.get("status") != "ready":
            raise RuntimeError(f"Unexpected trigger event: {event}")

        result = f"Completed after waiting. Message: {self.message}"
        self.log.info(result)

        # Return value is auto-pushed to XCom as key="return_value"
        return result


# ---------------------------------------------------------------------------
# Branching logic
# ---------------------------------------------------------------------------
def choose_branch(**context):
    """
    Branch on the `target_date` param: even day -> deferrable, odd day -> sensor.

    Shows params and conf SIDE BY SIDE:
      - context["params"]        -> declared defaults, with any conf merged in
                                    (core.dag_run_conf_overrides_params=True default)
      - context["dag_run"].conf  -> the RAW json supplied for this run (may be empty)

    So triggering with --conf '{"target_date": "2026-01-15"}' (or the UI date
    picker) flows into params["target_date"] and flips the branch.
    """
    params = context["params"]
    raw_conf = context["dag_run"].conf or {}

    # Print both so you can compare them in the task log.
    print(f"[branch] raw dag_run.conf = {raw_conf}")
    print(f"[branch] resolved params  = {dict(params)}")

    date_str = params["target_date"]
    day = datetime.strptime(date_str, "%Y-%m-%d").day
    chosen = "wait_with_deferrable" if day % 2 == 0 else "wait_with_sensor"
    print(f"[branch] target_date={date_str} day={day} -> {chosen}")
    return chosen


# ---------------------------------------------------------------------------
# Merge task — pulls from whichever branch ran
# ---------------------------------------------------------------------------
def merge_results(**context):
    ti = context["ti"]

    # Try to pull from deferrable branch
    deferred_result = ti.xcom_pull(task_ids="wait_with_deferrable", key="return_value")
    # Try to pull from sensor branch (sensor pushes nothing — just succeeds)
    sensor_result = "sensor completed (no XCom — sensors don't push values)"

    result = deferred_result if deferred_result else sensor_result
    print(f"[merge] Received result: {result}")
    ti.xcom_push(key="branch_result", value=result)


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------
default_args = {
    "owner": "bharath",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="02_sensor_and_deferrable_demo",
    start_date=datetime(2026, 1, 1),
    schedule="0 7 * * *",
    catchup=False,
    default_args=default_args,
    tags=["demo", "deferrable", "sensor", "params"],
    description="Demo: FileSensor reschedule mode vs deferrable operator",
    # -----------------------------------------------------------------------
    # DAG-level params: typed, validated, and rendered as a UI trigger form.
    # Each Param becomes a form widget (enum -> dropdown, format=date -> date
    # picker, integer+min/max -> bounded number, string -> text box). At run
    # time these are readable via context["params"] / {{ params.x }}, with any
    # dag_run.conf values merged over the defaults.
    # -----------------------------------------------------------------------
    params={
        "target_date": Param(
            "2026-01-14",
            type="string",
            format="date",   # UI renders a date picker
            title="Target date",
            description="Drives the branch: even day -> deferrable, odd day -> sensor.",
        ),
    },
) as dag:

    start = EmptyOperator(task_id="start")

    branch = BranchPythonOperator(
        task_id="choose_path",
        python_callable=choose_branch,
    )

    # -----------------------------------------------------------------------
    # Path A: FileSensor in reschedule mode
    # mode="reschedule": releases the worker slot between each poke.
    # task state cycles: running → up_for_reschedule → scheduled → running
    # This is the classic (non-async) way to avoid blocking worker slots.
    #
    # In production with MWAA/S3, you'd use:
    #   from airflow.providers.amazon.aws.sensors.s3 import S3KeySensorAsync
    #   S3KeySensorAsync(bucket_name="...", bucket_key="raw/orders/{{ ds }}/...")
    # -----------------------------------------------------------------------
    wait_with_sensor = FileSensor(
        task_id="wait_with_sensor",
        filepath="/opt/airflow/dags/dag_01_orders_pipeline.py",  # always exists — just for demo
        mode="reschedule",          # KEY: frees worker slot between polls
        poke_interval=10,           # check every 10s (state → up_for_reschedule between checks)
        timeout=120,                # raise AirflowSensorTimeout after 2 minutes
        soft_fail=False,            # True = skip instead of fail on timeout
    )

    # -----------------------------------------------------------------------
    # Path B: Custom deferrable operator
    # Worker slot is freed immediately; Triggerer handles the wait async.
    # State: running → deferred (slot freed) → scheduled → running → success
    # -----------------------------------------------------------------------
    wait_with_deferrable = WaitThenPrintOperator(
        task_id="wait_with_deferrable",
        wait_seconds=3,             # short for local dev; production: 60+ seconds
        message="Orders file is ready for processing",
    )

    # Both branches feed into merge (trigger_rule handles skipped upstream)
    merge = PythonOperator(
        task_id="merge_results",
        python_callable=merge_results,
        trigger_rule="none_failed_min_one_success",  # run even if one branch was skipped
    )

    end = EmptyOperator(task_id="end")

    start >> branch >> [wait_with_sensor, wait_with_deferrable] >> merge >> end
