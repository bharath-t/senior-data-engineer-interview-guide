"""
dag_05_retries_and_backoff.py
=============================
The retry lifecycle you can WATCH live in the Grid view.

dag_01 *configures* retries but its failing branch never fires (row_count is
hardcoded), so you never actually see a retry. This DAG deliberately fails so
you can observe every state transition and the exponential backoff timing.

Demonstrates:
  - `up_for_retry` → `running` cycle (a task that recovers)
  - retry_exponential_backoff timing: 30s, 60s, 120s ... (watch the gaps)
  - terminal `failed` after all retries are exhausted
  - `upstream_failed` propagation to a downstream task
  - trigger_rule="all_done": a cleanup task that runs even after failure
  - ti.try_number / ti.max_tries inside the task

Delays are intentionally short (30s base) so the whole thing plays out in a
couple of minutes instead of the production-style minutes/hours.

Layout (two independent branches from `start`):

    start
      ├─► flaky_then_succeeds   fails tries 1-2, succeeds on try 3  → recovers
      │        └─► after_recovery            (runs: upstream succeeded)
      │
      └─► always_fails          fails every try, exhausts retries   → failed
               ├─► after_failure            (upstream_failed — never runs)
               └─► cleanup   trigger_rule="all_done"  (runs anyway)
    end

Run it:
  docker compose exec scheduler airflow dags trigger retries_and_backoff_demo
Then open the Grid view and watch the two branches diverge.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator


# ---------------------------------------------------------------------------
# Task callables
# ---------------------------------------------------------------------------
def flaky_then_succeeds(**context):
    """
    Fails on the first two attempts, then succeeds on the third.

    ti.try_number is 1-based and increments each attempt. With retries=3 the
    attempts are try_number 1, 2, 3, 4. We raise while try_number <= 2, so the
    task goes: run(1) fail → up_for_retry → run(2) fail → up_for_retry →
    run(3) success. You'll see two pink retry markers then a green success.

    (If your Airflow version reports try_number differently, adjust the `<= 2`
    threshold — the teaching point is watching the up_for_retry cycle recover.)
    """
    ti = context["ti"]
    attempt = ti.try_number
    print(f"[flaky] attempt try_number={attempt} of max_tries={ti.max_tries + 1}")

    if attempt <= 2:
        raise RuntimeError(
            f"[flaky] simulated transient failure on attempt {attempt} "
            f"(e.g. source API 503) — will retry"
        )

    print(f"[flaky] recovered on attempt {attempt} — succeeding now")
    return {"recovered_on_attempt": attempt}


def after_recovery(**context):
    """Runs only because flaky_then_succeeds eventually succeeded."""
    ti = context["ti"]
    upstream = ti.xcom_pull(task_ids="flaky_then_succeeds", key="return_value")
    print(f"[after_recovery] upstream recovered: {upstream} — proceeding")


def always_fails(**context):
    """
    Fails on every attempt. With retries=2 it burns try_number 1, 2, 3 and then
    goes terminal `failed`. Watch the growing gap between attempts (exponential
    backoff: ~30s then ~60s).
    """
    ti = context["ti"]
    attempt = ti.try_number
    print(f"[always_fails] attempt try_number={attempt} of max_tries={ti.max_tries + 1}")
    raise RuntimeError(
        f"[always_fails] simulated permanent failure on attempt {attempt} "
        f"(e.g. bad credentials) — retries will not help"
    )


def after_failure(**context):
    """
    Never actually runs: its upstream (always_fails) ends `failed`, so this task
    is marked `upstream_failed`. Included to show failure propagation.
    """
    print("[after_failure] you should never see this log line")


def cleanup(**context):
    """
    Runs regardless of upstream success/failure because of
    trigger_rule='all_done'. This is the idiomatic pattern for teardown /
    alerting that must fire even when the pipeline failed.
    """
    print("[cleanup] running despite upstream failure (trigger_rule=all_done)")


# ---------------------------------------------------------------------------
# Default args — short, exponential backoff so it's watchable
# ---------------------------------------------------------------------------
default_args = {
    "owner": "bharath",
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,       # 30s, 60s, 120s ... doubles each retry
    "max_retry_delay": timedelta(minutes=5),  # cap on the backoff
    "email_on_failure": False,
}


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------
with DAG(
    dag_id="05_retries_and_backoff_demo",
    start_date=datetime(2026, 1, 1),
    schedule=None,                 # manual trigger only — this is a demo
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    tags=["demo", "retries", "backoff"],
    description="Watch retries, exponential backoff, terminal failure, and upstream_failed live",
) as dag:

    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end", trigger_rule="all_done")

    # --- Branch A: recovers after retries ---
    flaky = PythonOperator(
        task_id="flaky_then_succeeds",
        python_callable=flaky_then_succeeds,
        retries=3,                             # give it enough tries to recover
        retry_delay=timedelta(seconds=30),
    )

    recovered = PythonOperator(
        task_id="after_recovery",
        python_callable=after_recovery,
    )

    # --- Branch B: exhausts retries and fails permanently ---
    doomed = PythonOperator(
        task_id="always_fails",
        python_callable=always_fails,
        retries=2,                             # inherits exponential backoff from default_args
    )

    downstream_of_failure = PythonOperator(
        task_id="after_failure",
        python_callable=after_failure,         # will be marked upstream_failed
    )

    teardown = PythonOperator(
        task_id="cleanup",
        python_callable=cleanup,
        trigger_rule="all_done",               # runs even though always_fails failed
    )

    start >> flaky >> recovered >> end
    start >> doomed >> [downstream_of_failure, teardown]
    teardown >> end
