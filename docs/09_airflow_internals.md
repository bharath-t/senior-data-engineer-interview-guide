# 09 — Airflow Internals: Senior/Lead DE Interview Reference

**How to use this doc:** Read the keyword table first for a rapid orientation. Then read the detailed sections for the depth that separates senior candidates from juniors. Each section ends with an "In interviews:" tip. Work through the hands-on assets under `hands_on/airflow/` to get muscle memory.

---

## Table of Contents

1. [Keywords — Quick Reference](#keywords--quick-reference)
2. [Architecture: Components and Scheduler Loop](#1-architecture-components-and-scheduler-loop)
3. [Executor Types](#2-executor-types)
4. [DAG and Task Lifecycle](#3-dag-and-task-lifecycle)
5. [Task States](#4-task-states)
6. [XComs — Cross-task Communication](#5-xcoms--cross-task-communication)
7. [Deferrable Operators and the Triggerer](#6-deferrable-operators-and-the-triggerer)
8. [Retries, SLAs, Pools, Priority Weight](#7-retries-slas-pools-priority-weight)
9. [Scheduling Model](#8-scheduling-model)
10. [Connections and Variables](#9-connections-and-variables)
11. [MWAA — Managed Workflows for Apache Airflow](#10-mwaa--managed-workflows-for-apache-airflow)
12. [Operators — The Taxonomy](#11-operators--the-taxonomy)
13. [TaskFlow API](#12-taskflow-api)
14. [Branching and Control Flow](#13-branching-and-control-flow)
15. [TaskGroups](#14-taskgroups)
16. [Hooks](#15-hooks)
17. [Providers Packages](#16-providers-packages)
18. [Custom Operators and Custom Hooks](#17-custom-operators-and-custom-hooks)
19. [Comparison Table: Operator vs Hook vs Sensor vs Task](#18-comparison-table-operator-vs-hook-vs-sensor-vs-task)
20. [Dynamic Task Mapping](#19-dynamic-task-mapping)
21. [Datasets and Data-Aware Scheduling](#20-datasets-and-data-aware-scheduling)
22. [Idempotency, Catchup, and Backfill Patterns](#21-idempotency-catchup-and-backfill-patterns)
23. [Sensors Deep Dive](#22-sensors-deep-dive)
24. [Testing and Local Validation](#23-testing-and-local-validation)
25. [Production Troubleshooting](#24-production-troubleshooting)
26. [CLI Cheat Sheet](#25-cli-cheat-sheet)
27. [Airflow 2 vs Airflow 3 (2025)](#26-airflow-2-vs-airflow-3-2025)
28. [The Airflow UI: Admin, Browse, and Security Menus](#27-the-airflow-ui-admin-browse-and-security-menus)
29. [Scenarios](#scenarios)
30. [Q&A](#qa)

---

## Keywords — Quick Reference

| Term | One-line definition |
|---|---|
| **Scheduler** | The process that parses DAG files, determines which tasks are ready to run, and submits them to the executor |
| **Executor** | The mechanism that decides *how* tasks run — locally in one process, on Celery workers, or as Kubernetes pods |
| **Webserver** | Flask-based UI; reads metadata DB; does not schedule or run tasks itself |
| **Triggerer** | Lightweight async process (added in 2.2) that watches deferrable task conditions so workers are not blocked waiting |
| **Metadata DB** | Postgres (or MySQL) database that is the single source of truth for all DAG runs, task instances, connections, variables, and XComs |
| **DAG** | Directed Acyclic Graph — a Python file defining tasks and their dependencies; no cycles allowed |
| **DAG Run** | One execution of a DAG, tied to a `logical_date` (formerly `execution_date`) |
| **Task Instance** | One run of one task inside one DAG Run |
| **XCom** | A small value pushed/pulled between tasks; stored in the metadata DB |
| **Deferrable Operator** | An operator that suspends itself into the Triggerer (freeing the worker slot) while waiting for an external event |
| **LocalExecutor** | Runs tasks as sub-processes on the same machine as the scheduler; fine for dev/single-node |
| **CeleryExecutor** | Distributes tasks to a pool of worker nodes via a message broker (Redis or RabbitMQ); production-grade horizontal scale |
| **KubernetesExecutor** | Spins up a fresh pod per task; full isolation, no idle workers, but pod-start latency per task |
| **CeleryKubernetesExecutor** | Hybrid: Celery for normal tasks, Kubernetes for tasks that need isolation |
| **Pool** | A named slot-counting resource limiter; tasks in the same pool compete for finite slots |
| **Priority Weight** | Integer that breaks ties when the scheduler picks the next queued task to execute |
| **SLA** | Service Level Agreement — a max duration expectation; Airflow emails/calls a callback if a task or DAG misses it |
| **logical_date** | The data interval start for this DAG Run; what was called `execution_date` before Airflow 2.2 |
| **data_interval_start** | Alias for logical_date; explicit in the `context` dict |
| **data_interval_end** | The end of the data interval; for a daily DAG, it is logical_date + 1 day |
| **schedule** | The parameter that sets run cadence (replaces `schedule_interval` in Airflow 2.4+); accepts cron, timedelta, Dataset, or None |
| **catchup** | Boolean (default `True`); when `True`, Airflow backfills all missed intervals since `start_date` on first activation |
| **Connection** | A named object in the metadata DB (or Secrets Manager) holding host, port, login, password, schema, extras for a data system |
| **Variable** | A key/value pair stored in the metadata DB (or Secrets Manager); retrieved with `Variable.get('key')` |
| **SecretsManagerBackend** | The Airflow secrets backend class that reads Connections and Variables from AWS Secrets Manager |
| **MWAA** | Amazon Managed Workflows for Apache Airflow — fully managed Airflow on AWS; you manage only DAGs, plugins, and requirements |
| **Sensor** | An operator that polls for a condition (file exists, S3 key present, SQL row count > 0) before allowing downstream tasks |
| **Action Operator** | An operator that *does* something — runs Python, Bash, a SQL statement, or a Spark job |
| **Transfer Operator** | An operator that moves data between two systems (e.g. S3ToRedshiftOperator) in a single task |
| **EmptyOperator** | A no-op task used to mark structural milestones (start/end, join points); formerly called DummyOperator |
| **Hook** | A reusable interface to an external system (Postgres, S3, HTTP, etc.) that reads its credentials from an Airflow Connection |
| **TaskFlow API** | The `@dag` / `@task` decorator syntax introduced in Airflow 2.0; XCom passing between `@task` functions is implicit (return value = input arg) |
| **BranchPythonOperator** | An operator whose callable returns one (or a list of) task_id(s); all other branches are marked `skipped` |
| **trigger_rule** | Per-task setting controlling when the task becomes eligible to run based on upstream states; default is `all_success` |
| **TaskGroup** | A visual/logical grouping of tasks in the UI; replaces the deprecated SubDagOperator |
| **Provider package** | A separately-installable PyPI package (`apache-airflow-providers-*`) that ships operators, hooks, sensors, and triggers for a specific system |
| **BaseOperator** | The abstract base class all operators inherit from; defines `execute(self, context)` as the entry point |
| **BaseHook** | The abstract base class all hooks inherit from; provides `get_connection(conn_id)` to load credentials |
| **plugins/ folder** | A directory (or zip in MWAA) Airflow scans at startup; Python files there can register custom operators, hooks, and macros via `AirflowPlugin` |
| **Dynamic Task Mapping** | Airflow 2.3+ feature allowing a single task definition to expand at runtime into N mapped task instances via `.expand()` or `.partial().expand()` |
| **.expand()** | Method on an operator or `@task` that produces one task instance per element of the supplied list or XCom result |
| **.partial()** | Used with `.expand()` to supply the arguments that are the same for every mapped instance |
| **expand_kwargs** | Variant of `.expand()` that accepts a list of dicts, mapping each dict as keyword arguments to one task instance |
| **map_index** | Zero-based integer identifying each mapped task instance; visible in the UI Grid as a sub-row |
| **max_map_length** | Config key (`core.max_map_length`, default 1024) that caps how many mapped task instances one mapping call can produce |
| **Dataset** | A named logical resource (URI string) that a task declares as an outlet (producer) or an inlet (consumer); introduced in 2.4 |
| **Data-aware scheduling** | Scheduling model where a DAG is triggered when all its inlet Datasets have been updated, rather than on a time interval |
| **Asset** | Airflow 3 rename of Dataset; same concept, new name |
| **Idempotent task** | A task that produces the same result regardless of how many times it is run for the same logical_date; safe to re-run or backfill |
| **backfill** | CLI command (`airflow dags backfill`) that creates and runs DAG Runs for a historical date range without pausing the live DAG |
| **poke mode** | Default sensor execution mode: the sensor occupies a worker slot continuously, calling `poke()` in a sleep loop until the condition is true or timeout is reached |
| **reschedule mode** | Sensor mode where the slot is released between polls; task state alternates `running` → `up_for_reschedule` → `running`; slot-efficient but adds scheduler overhead per poll |
| **poke_interval** | Seconds between sensor polls (used in both poke and reschedule mode) |
| **exponential_backoff** | Sensor flag (`mode="reschedule"` only) that doubles the wait interval between each failed poke up to `max_wait` |
| **deferrable sensor** | A sensor that calls `self.defer()` instead of poling in a loop; the Triggerer handles the async wait; frees the worker slot entirely while waiting |
| **dag.test()** | Method that runs a DAG in-process (no workers, no metadata DB required) for fast local unit testing |
| **airflow tasks test** | CLI command that runs a single task instance locally, writing logs to stdout, without writing state to the metadata DB |
| **zombie task** | A running task whose worker process died without updating the metadata DB; the scheduler detects zombie tasks via the heartbeat mechanism and marks them failed |
| **parallelism** | Global Airflow config key (core.parallelism) capping total concurrent task instances across all DAGs and all executors |
| **dag_concurrency / max_active_tasks_per_dag** | Config keys limiting concurrent task instances for a single DAG across all its active runs |

---

## 1. Architecture: Components and Scheduler Loop

### Components

Airflow has five processes. Each does one job.

```
┌─────────────┐     reads/writes     ┌──────────────────┐
│  Webserver  │ ──────────────────► │   Metadata DB    │
│  (Flask UI) │                      │  (Postgres/MySQL) │
└─────────────┘                      └──────────────────┘
                                             ▲  ▲
┌─────────────┐  submits task instances      │  │
│  Scheduler  │ ──────────────────────────── ┘  │
│             │                                  │
│             │──► Executor ──► Workers ──────── ┘
└─────────────┘
                                      ▲
┌─────────────┐   triggers resume     │
│  Triggerer  │ ─────────────────────┘
│  (asyncio)  │
└─────────────┘
```

**Webserver** — stateless HTTP process. It only reads the metadata DB; it does not run or schedule anything. You can restart it with zero impact on running tasks.

**Scheduler** — the brain. One (or two for HA) scheduler processes run continuously. It does:
1. Parses DAG files on disk (every `min_file_process_interval` seconds, default 30s).
2. Decides which DAG Runs need to be created based on `schedule` + `catchup`.
3. Evaluates task dependencies; marks tasks `scheduled` when all upstream tasks are `success`.
4. Submits ready tasks to the Executor and records `queued` state in the metadata DB.

**Executor** — runs inside the scheduler process conceptually; the executor's `heartbeat()` is called each scheduler loop tick. It dispatches tasks to the actual compute (local subprocess, Celery broker, K8s API).

**Workers (Celery/K8s)** — the processes that actually run operator `execute()` methods. They write state updates back to the metadata DB.

**Triggerer** — a separate asyncio event loop process. Deferrable tasks hand a `Trigger` object to the Triggerer and free the worker slot. The Triggerer watches the condition; when it fires, it marks the task instance `scheduled` again so it re-acquires a worker slot to complete.

**Metadata DB** — everything lives here: DAG Runs, Task Instances, XComs, Connections, Variables, Logs (optionally — usually S3/GCS). Postgres is strongly preferred over MySQL for production.

### Scheduler Loop (simplified)

```
Every ~1 second:
  1. heartbeat_dag_processor()      ← trigger DAG file re-parse if needed
  2. _do_scheduling_with_stats()
       a. create_dag_runs()         ← for active DAGs whose next interval has passed
       b. schedule_dag_run()        ← evaluate tasks in each run; mark `scheduled`
       c. executor.heartbeat()      ← submit queued tasks, receive state callbacks
  3. _emit_pool_metrics()
```

In interviews: If asked "what does the Airflow scheduler actually do every second?" — this loop is the answer. Most candidates say "it schedules DAGs." Say "it parses files, evaluates task states, and calls the executor heartbeat."

---

## 2. Executor Types

### LocalExecutor

Runs each task as a sub-process on the scheduler's machine using `subprocess.Popen`. No broker needed.

```ini
# airflow.cfg
[core]
executor = LocalExecutor
```

- Max parallelism: limited by the machine's CPU/RAM.
- `parallelism` config key caps total concurrent tasks (default 32).
- Good for: dev, single-node deployments, MWAA small environments.
- Bad for: multi-node horizontal scale.

### CeleryExecutor

Sends tasks to a Celery task queue (Redis or RabbitMQ as broker). Multiple worker nodes pull from the queue.

```ini
[core]
executor = CeleryExecutor

[celery]
broker_url = redis://redis:6379/0
result_backend = db+postgresql://airflow:airflow@postgres/airflow
worker_concurrency = 16    # tasks per worker process
```

- Workers run `airflow celery worker` as a separate process (or container).
- A Celery Flower UI is optional for monitoring workers.
- Scale out by adding more worker nodes — broker load-balances.
- Bad for: isolation — all tasks share the same worker environment.

### KubernetesExecutor

Each task gets a fresh Kubernetes pod. The scheduler calls the K8s API to create a pod; the pod runs the task, reports back, and is deleted.

```ini
[core]
executor = KubernetesExecutor

[kubernetes]
namespace = airflow
worker_container_repository = my-ecr/airflow-worker
worker_container_tag = latest
pod_template_file = /opt/airflow/pod_template.yaml
```

- Full isolation: different Python dependencies per task via different images.
- No idle workers — you pay only when tasks run.
- Startup latency: 20-60s per pod (image pull, scheduling).
- Bad for: high-frequency short tasks (pod overhead dominates).

### Comparison Table

| Executor | Scale-out | Isolation | Idle Cost | Startup Latency | Use case |
|---|---|---|---|---|---|
| LocalExecutor | No | None | Low | None | Dev, small prod |
| CeleryExecutor | Yes | Shared env | Medium (idle workers) | ~1s | Standard prod |
| KubernetesExecutor | Yes | Full (pod) | Near-zero | 20-60s | Heterogeneous deps |
| CeleryKubernetesExecutor | Yes | Mixed | Medium | Mixed | Most tasks Celery, a few K8s |

In interviews: "We used CeleryExecutor with Redis broker — four worker nodes, `worker_concurrency = 16`, so 64 concurrent tasks. We moved heavy ML tasks to KubernetesExecutor because they needed different Python packages from the ETL tasks." That answer proves real use.

---

## 3. DAG and Task Lifecycle

### DAG lifecycle

```
File on disk → Scheduler parses it → DagModel created in metadata DB
→ DAG activated (is_paused=False)
→ Scheduler creates DagRun objects based on schedule + start_date
→ DagRun moves: Queued → Running → Success/Failed
```

### Task lifecycle inside a DAG Run

```
Task defined in DAG
  → Scheduler evaluates dependencies
  → TaskInstance created: state = none
  → Dependencies met: state = scheduled
  → Executor picks it up: state = queued
  → Worker starts running it: state = running
  → Operator execute() returns: state = success
     OR raises exception: state = failed → retry? → up_for_retry → running again
```

Key config in a DAG:

```python
from datetime import datetime, timedelta
from airflow import DAG

default_args = {
    "owner": "bharath",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,   # 5m, 10m, 20m ...
    "max_retry_delay": timedelta(hours=1),
    "email_on_failure": True,
    "email": ["bharath@example.com"],
    "sla": timedelta(hours=2),           # per-task SLA
}

with DAG(
    dag_id="orders_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule="0 6 * * *",               # 6 AM UTC daily
    catchup=False,
    default_args=default_args,
    tags=["finance", "orders"],
) as dag:
    ...
```

In interviews: "We always set `catchup=False` unless we specifically need backfilling, because the default `True` surprises engineers on first activation — Airflow starts creating hundreds of past runs."

---

## 4. Task States

The metadata DB stores a `state` column on every `TaskInstance`. These are the values you must know:

| State | Meaning |
|---|---|
| `none` | Task instance exists but has not been evaluated yet |
| `scheduled` | Scheduler decided this task is ready; waiting for executor to pick it up |
| `queued` | Executor accepted it; sitting in the execution queue |
| `running` | Worker is actively executing it |
| `success` | Finished without exception |
| `failed` | Raised an exception, all retries exhausted |
| `up_for_retry` | Failed, but retries remain; will be rescheduled after `retry_delay` |
| `up_for_reschedule` | Used by sensors in reschedule mode; frees the slot between polls |
| `skipped` | Upstream branch operator decided this path should not run |
| `upstream_failed` | An upstream task failed and propagated failure here |
| `sensing` | Legacy sensor state (deprecated) |
| `deferred` | Task handed off to Triggerer; worker slot is freed |
| `removed` | Task was in the DAG but has been removed from the code |

In interviews: "Deferred is the state that most candidates don't mention. It means the task gave up its worker slot but is still alive inside the Triggerer — that's what makes deferrable operators slot-efficient."

---

## 5. XComs — Cross-task Communication

XCom stands for "cross-communication." Tasks push values; other tasks pull them.

### Where XComs are stored

XComs are stored as rows in the `xcom` table in the **metadata DB** (Postgres). The value is serialized (pickled or JSON, depending on `enable_xcom_pickling` config).

```
Table: xcom
Columns: dag_id, run_id, task_id, map_index, key, value, timestamp
```

### Size limit

**There is no hard byte limit enforced by default** — but every XCom is a round-trip to the metadata DB. Large XComs (> a few KB) will:
- Slow down the metadata DB under load.
- Risk hitting Postgres `bytea` column size limits if pickling.

**Practical rule: XComs should carry small scalars — IDs, counts, file paths, status strings. Never push an entire DataFrame via XCom.**

For large data, push the S3 path or a database table name as the XCom value; the downstream task reads the actual data from S3/DB.

### Push/Pull

```python
# Push — return value from execute() is auto-pushed as xcom_push(key="return_value")
def extract(**context):
    return {"row_count": 50000, "s3_path": "s3://bucket/data/2026-01-01.parquet"}

# Or explicit push
def extract(**context):
    context["ti"].xcom_push(key="s3_path", value="s3://bucket/data/2026-01-01.parquet")

# Pull
def transform(**context):
    ti = context["ti"]
    s3_path = ti.xcom_pull(task_ids="extract_task", key="s3_path")
    row_count = ti.xcom_pull(task_ids="extract_task", key="return_value")["row_count"]
```

### Jinja template access

```python
# In a BashOperator or SQL string — access XCom without writing Python
bash_command="echo {{ ti.xcom_pull(task_ids='extract_task', key='s3_path') }}"
```

### Custom XCom backends

Airflow 2.0+ supports custom `BaseXCom` backends. A common production pattern:

```ini
[core]
xcom_backend = airflow.providers.amazon.aws.xcom_backends.s3.S3XComBackend
```

With this, the value is stored in S3 and the metadata DB row just holds the S3 URI. This removes the metadata DB bottleneck for larger payloads.

In interviews: "We hit a problem where a task was pushing 200 MB of feature importance scores as an XCom. The metadata DB was getting hammered. We switched to the S3 XCom backend — the DB row just stores the S3 path, the actual bytes go to S3. Immediately resolved the issue."

---

## 6. Deferrable Operators and the Triggerer

### The problem with traditional sensors

A classic `S3KeySensor` runs inside a worker slot for its entire `timeout`. If you're waiting 4 hours for an upstream file, that worker slot is blocked for 4 hours. With 20 such sensors, 20 slots are wasted.

### How deferrable operators work

```
1. Task starts on a worker → calls self.defer(trigger=MyTrigger(...), method_name="execute_complete")
2. Worker raises DeferredTask exception → Airflow sets state = deferred, frees worker slot
3. Triggerer picks up the Trigger object → runs it in its asyncio event loop
4. When Trigger fires → Triggerer sets task state = scheduled
5. Scheduler sees scheduled → puts task back in queue
6. Worker picks it up again → calls execute_complete(event=...) to finish
```

### Triggerer process

The Triggerer runs as a separate process: `airflow triggerer`. It uses Python's `asyncio` event loop — one Triggerer can handle thousands of concurrent triggers because they are async I/O, not blocking threads.

```ini
[triggerer]
default_capacity = 1000   # max concurrent triggers per triggerer process
```

### Example: S3KeySensorAsync (deferrable)

```python
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensorAsync

wait_for_file = S3KeySensorAsync(
    task_id="wait_for_raw_file",
    bucket_name="my-data-lake",
    bucket_key="raw/orders/{{ ds }}/part-00000.parquet",
    aws_conn_id="aws_default",
    poke_interval=60,       # check every 60s inside the Triggerer (async, no worker slot)
    timeout=4 * 3600,       # raise AirflowSensorTimeout after 4 hours
)
```

### Trigger class internals (what you write if you build your own)

```python
from airflow.triggers.base import BaseTrigger, TriggerEvent

class MyS3Trigger(BaseTrigger):
    def __init__(self, bucket, key):
        self.bucket = bucket
        self.key = key

    def serialize(self):
        # Must be JSON-serializable — stored in metadata DB
        return ("my_module.MyS3Trigger", {"bucket": self.bucket, "key": self.key})

    async def run(self):
        import aiobotocore.session
        session = aiobotocore.session.get_session()
        async with session.create_client("s3") as client:
            while True:
                try:
                    await client.head_object(Bucket=self.bucket, Key=self.key)
                    yield TriggerEvent({"status": "found"})
                    return
                except Exception:
                    await asyncio.sleep(60)
```

In interviews: "The key insight is that deferrable operators free the worker slot. In our Celery setup with 32 slots total, switching 15 S3 sensors to deferrable sensors freed up almost half our capacity. The Triggerer handled the waiting in async I/O."

---

## 7. Retries, SLAs, Pools, Priority Weight

### Retries

Set at task or DAG level via `default_args`:

```python
retries = 3                              # number of retries after first failure
retry_delay = timedelta(minutes=5)       # wait between retries
retry_exponential_backoff = True         # 5m, 10m, 20m (doubles each time)
max_retry_delay = timedelta(hours=2)     # cap on exponential backoff
```

When a task fails: state → `failed` → if retries remain: state → `up_for_retry` → after `retry_delay`: state → `scheduled` → `queued` → `running`. After all retries exhausted: state stays `failed`.

### SLAs (Service Level Agreements)

SLA = "this task should complete within X time from the DAG Run's `logical_date`."

```python
# Per-task SLA
from datetime import timedelta
t1 = PythonOperator(
    task_id="load_orders",
    python_callable=load_orders,
    sla=timedelta(hours=3),   # task should finish within 3h of logical_date
)
```

```python
# DAG-level SLA miss callback
def sla_miss_callback(dag, task_list, blocking_task_list, slas, blocking_tis):
    # send PagerDuty alert, Slack message, etc.
    print(f"SLA missed for tasks: {task_list}")

with DAG(
    ...,
    sla_miss_callback=sla_miss_callback,
) as dag:
    ...
```

SLA misses are checked by the scheduler in a background loop. A miss is logged to the metadata DB (`sla_miss` table) and the callback is fired. SLA miss does NOT stop or fail the task — it just alerts.

### Pools

Pools let you limit concurrency for a group of tasks independently of the global `parallelism` setting.

```python
# Create pool: Airflow UI → Admin → Pools, or:
airflow pools set db_pool 5 "Max 5 concurrent DB load tasks"

# Use in operator
PythonOperator(
    task_id="load_to_redshift",
    python_callable=load_fn,
    pool="db_pool",        # this task competes for 1 of 5 slots in db_pool
    pool_slots=1,          # how many pool slots this task uses (default 1)
)
```

Use case: You have 30 tasks that all write to the same Redshift cluster. Without a pool, all 30 run at once and kill the DB. A pool of 5 ensures at most 5 run at a time.

### Priority Weight

When multiple tasks are `queued`, the scheduler picks by `priority_weight` (higher = runs first) then by `queue` (Celery queue name).

```python
PythonOperator(
    task_id="critical_revenue_load",
    python_callable=fn,
    priority_weight=10,    # will run before tasks with weight 1 (default)
    weight_rule="absolute",  # "downstream", "upstream", or "absolute"
)
```

`weight_rule`:
- `absolute` — use the value as-is.
- `downstream` — weight = task's weight + sum of all downstream weights. Prioritises tasks that unblock the most.
- `upstream` — weight = task's weight + sum of all upstream weights. Rarely useful.

In interviews: "We had a pool of 10 Redshift slots. Revenue pipeline had `priority_weight=10`, dev/test pipelines had `priority_weight=1`. During peak hours, dev tasks waited — revenue tasks always ran first."

---

## 8. Scheduling Model

### schedule (formerly schedule_interval)

```python
# Airflow 2.4+ preferred
schedule="0 6 * * *"              # cron string — 6 AM UTC daily
schedule=timedelta(hours=1)       # timedelta
schedule=None                      # manual trigger only
schedule=[my_dataset]              # Dataset-based trigger (data-aware scheduling)

# Airflow <2.4 (still works)
schedule_interval="@daily"        # preset: @hourly, @daily, @weekly, @monthly
```

### logical_date vs execution_date

In Airflow <2.2, the parameter was `execution_date`. It was confusingly named — the "execution date" is actually the **start of the data interval**, not when the task runs.

Airflow 2.2 renamed it to `logical_date`. The old name still exists as an alias for backward compatibility.

```
DAG: daily, schedule="0 0 * * *", start_date=2026-01-01

DAG Run created at: 2026-01-02 00:00 UTC
  logical_date         = 2026-01-01 00:00 UTC   ← START of the data window
  data_interval_start  = 2026-01-01 00:00 UTC   ← same thing
  data_interval_end    = 2026-01-02 00:00 UTC   ← end of the data window
  run_id               = scheduled__2026-01-01T00:00:00+00:00
```

The run for data interval 2026-01-01 executes on 2026-01-02. This is intentional — the assumption is that 2026-01-01's data is complete by midnight, then you process it.

In Jinja templates:
```
{{ ds }}                 # logical_date as YYYY-MM-DD string: "2026-01-01"
{{ ds_nodash }}          # "20260101"
{{ data_interval_start }} # full datetime
{{ data_interval_end }}   # full datetime
{{ next_ds }}            # data_interval_end as YYYY-MM-DD
```

### catchup

```python
catchup=True   # default — creates DAG Runs for all missed intervals since start_date
catchup=False  # only create runs from "now" forward
```

**Warning:** If you set `start_date=datetime(2020, 1, 1)` and `catchup=True` and activate the DAG in 2026, Airflow will try to create ~2,190 daily DAG Runs. This hammers the metadata DB and the scheduler.

Best practice: Set `catchup=False` by default. For deliberate backfills, use the CLI:

```bash
airflow dags backfill --start-date 2026-01-01 --end-date 2026-03-31 orders_pipeline
```

### max_active_runs

Caps how many DAG Runs of the same DAG can be in `running` state simultaneously.

```python
with DAG(
    ...,
    max_active_runs=3,    # at most 3 concurrent runs of this DAG
    max_active_tasks=10,  # at most 10 concurrent task instances across all runs of this DAG
) as dag:
```

In interviews: "Catchup=True caught us off guard on our first MWAA deployment. The DAG had a 2020 start_date. We activated it and the scheduler queued 1,800 runs. We had to pause it, clear all runs, set catchup=False, and re-activate."

---

## 9. Connections and Variables

### Connections

A Connection is a named set of credentials for an external system. Stored in the `connection` table in the metadata DB (encrypted with the Fernet key).

Fields: `conn_id`, `conn_type`, `host`, `port`, `login`, `password`, `schema`, `extra` (JSON blob for driver-specific kwargs).

```python
from airflow.hooks.base import BaseHook

conn = BaseHook.get_connection("my_redshift")
print(conn.host)      # redshift-cluster.us-east-1.redshift.amazonaws.com
print(conn.port)      # 5439
print(conn.login)     # airflow_user
print(conn.password)  # <decrypted>
print(conn.extra_dejson)  # {"sslmode": "require"}
```

Create via UI: Admin → Connections → +
Create via CLI:

```bash
airflow connections add my_redshift \
  --conn-type redshift \
  --conn-host redshift-cluster.us-east-1.redshift.amazonaws.com \
  --conn-port 5439 \
  --conn-login airflow_user \
  --conn-password secret123 \
  --conn-schema analytics
```

### Variables

Key/value pairs. Values are strings (you JSON-encode complex objects yourself).

```python
from airflow.models import Variable

# Get a scalar
env = Variable.get("environment")                    # "production"

# Get with default (avoids KeyError on missing)
bucket = Variable.get("s3_data_bucket", default_var="my-default-bucket")

# Get a JSON-encoded variable, deserialise automatically
config = Variable.get("pipeline_config", deserialize_json=True)
# config is now a Python dict
```

**Variable reads hit the metadata DB on every call.** In a tight loop, cache the value in a local variable. Or use `Variable.get` only at task start (not during DAG parsing — DAG parsing happens every 30 seconds and a Variable.get at parse time adds a DB query every 30s per scheduler loop).

In interviews: "We had a DAG that called `Variable.get` at the top level of the file, not inside a task. Every time the scheduler re-parsed the DAG file — every 30 seconds — it hit the metadata DB. With 50 DAGs doing this, we had ~100 extra DB queries per minute just from parsing. We moved all Variable.get calls inside PythonCallable functions."

---

## 10. MWAA — Managed Workflows for Apache Airflow

### What MWAA manages for you

| You manage | AWS manages |
|---|---|
| `dags/` S3 folder | Scheduler, Webserver, Workers, Triggerer processes |
| `plugins/` S3 folder | Metadata DB (Aurora Postgres) |
| `requirements.txt` S3 file | VPC, networking, IAM roles |
| Environment configuration (console/CloudFormation) | Scaling, patching, upgrades |

> **"I never saw a metadata DB in MWAA" — that's expected.** Airflow *always* needs a metadata Postgres (DAG runs, task instances, XComs, connections). MWAA runs a managed **Aurora PostgreSQL** for it that you don't provision, connect to, or query — it's fully hidden behind the service. Same DB, just abstracted. If you self-host Airflow you'd manage that Postgres yourself.

### Environment configuration

In the MWAA console (or CloudFormation/Terraform):

- **DAGs S3 path**: `s3://my-bucket/airflow/dags/`
- **Plugins S3 path**: `s3://my-bucket/airflow/plugins.zip`
- **Requirements S3 path**: `s3://my-bucket/airflow/requirements.txt`
- **Environment class**: `mw1.small`, `mw1.medium`, `mw1.large`, `mw1.xlarge`, `mw1.2xlarge`
- **Min/Max workers**: auto-scaling range for CeleryExecutor workers
- **Airflow configuration overrides**: key/value pairs that override `airflow.cfg` settings

The Airflow configuration overrides field is where you set things like:

```
core.parallelism = 50
core.dag_file_processor_timeout = 120
scheduler.min_file_process_interval = 60
webserver.default_ui_timezone = Asia/Kolkata
```

### Secrets Manager integration — the detail that matters

MWAA can pull Connections and Variables from **AWS Secrets Manager** instead of (or in addition to) the metadata DB. This is the production-grade pattern — no plaintext credentials in the Airflow UI.

#### Secret naming convention

```
Connections: airflow/connections/{conn_id}
Variables:   airflow/variables/{var_name}
```

Examples:
```
airflow/connections/my_redshift
airflow/connections/aws_default
airflow/variables/s3_data_bucket
airflow/variables/pipeline_config
```

#### Secret value format (Connection)

The secret value for a connection is a **URI string** or a **JSON dict**:

```
# URI format (preferred)
postgresql://airflow_user:secret123@redshift-cluster.us-east-1.redshift.amazonaws.com:5439/analytics

# JSON format
{
  "conn_type": "redshift",
  "host": "redshift-cluster.us-east-1.redshift.amazonaws.com",
  "port": 5439,
  "login": "airflow_user",
  "password": "secret123",
  "schema": "analytics"
}
```

#### Airflow config keys to enable the backend

Set these in the MWAA **Airflow configuration overrides** (console) or in `airflow.cfg`:

```ini
[secrets]
backend = airflow.providers.amazon.aws.secrets.secrets_manager.SecretsManagerBackend
backend_kwargs = {"connections_prefix": "airflow/connections", "variables_prefix": "airflow/variables", "profile_name": null}
```

- **`backend`**: the Python import path to the backend class. The class is `SecretsManagerBackend` in `airflow.providers.amazon.aws.secrets.secrets_manager`.
- **`backend_kwargs`**: a JSON dict passed to the class `__init__`. Keys:
  - `connections_prefix`: prefix for Connection secrets (default: `"airflow/connections"`)
  - `variables_prefix`: prefix for Variable secrets (default: `"airflow/variables"`)
  - `profile_name`: AWS profile; set `null` in MWAA (uses the environment's IAM role)
  - `sep`: separator between prefix and name (default: `"/"`)

#### Lookup order

When code calls `BaseHook.get_connection("my_redshift")` or `Variable.get("bucket")`, Airflow checks:

1. Secrets Manager (if backend is configured)
2. Environment variables (`AIRFLOW_CONN_MY_REDSHIFT` / `AIRFLOW_VAR_BUCKET`)
3. Metadata DB

In MWAA, environment variables can be set in the MWAA console under **"Environment variables"** — these become actual shell env vars on the workers and scheduler.

#### IAM policy required

The MWAA execution role needs:

```json
{
  "Effect": "Allow",
  "Action": [
    "secretsmanager:GetSecretValue",
    "secretsmanager:DescribeSecret"
  ],
  "Resource": "arn:aws:secretsmanager:ap-south-1:123456789012:secret:airflow/*"
}
```

#### MWAA environment variables vs Airflow Variables vs Airflow config overrides

| What | Where to set | Use for |
|---|---|---|
| Airflow config key (e.g. `core.parallelism`) | MWAA console → "Airflow configuration overrides" | Tuning Airflow behaviour |
| Runtime env var (e.g. `MY_APP_ENV=prod`) | MWAA console → "Environment variables" | Non-Airflow config your tasks read via `os.environ` |
| Airflow Variable (e.g. `s3_bucket`) | Secrets Manager at `airflow/variables/s3_bucket` | DAG-level config your tasks read via `Variable.get` |
| Connection credentials | Secrets Manager at `airflow/connections/conn_id` | Credentials for external systems |

In interviews: "In MWAA, we never store credentials in the Airflow UI. All connections go to Secrets Manager under `airflow/connections/{id}`. We set `secrets.backend` to `SecretsManagerBackend` and `secrets.backend_kwargs` with the prefix in the MWAA console configuration overrides. The execution role has `secretsmanager:GetSecretValue` on `arn:...:secret:airflow/*`. Variables go under `airflow/variables/{name}` — same pattern."

### MWAA executor

MWAA uses **CeleryExecutor** internally. You do not control the broker (it is managed by AWS). You control `min_workers` and `max_workers` in the console, and MWAA auto-scales workers.

### MWAA Airflow version

MWAA supports specific Airflow minor versions. At time of writing: 2.4.x, 2.5.x, 2.6.x, 2.7.x, 2.8.x. Each version is tied to a specific Python version. Check the MWAA release notes — providers (`apache-airflow-providers-*`) may need explicit pinning in `requirements.txt`.

### MWAA Triggerer

Triggerer is available on MWAA from Airflow 2.4+. It runs as a managed process — you do not start it yourself. Deferrable operators work out of the box.

---

## 11. Operators — The Taxonomy

Airflow has three broad categories of operators. Every task in a DAG is one of these.

### Action operators — they *do* something

| Operator | What it does |
|---|---|
| `PythonOperator` | Calls any Python callable; most flexible |
| `BashOperator` | Runs a shell command; good for wrapping scripts |
| `EmptyOperator` | No-op; used as structural anchor (start, end, join) |
| `PythonVirtualenvOperator` | Runs Python in an isolated virtualenv; useful for dependency conflicts |
| `BranchPythonOperator` | Like PythonOperator but returns a task_id to follow; rest are skipped |

```python
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

start = EmptyOperator(task_id="start")

run_script = BashOperator(
    task_id="run_dbt",
    bash_command="dbt run --select orders+ --target prod",
)

def my_callable(**context):
    print(f"Running for {context['ds']}")

python_task = PythonOperator(
    task_id="python_step",
    python_callable=my_callable,
)
```

**EmptyOperator for structure:** Use it to create explicit start/end nodes in a DAG and fan-in join points. It is cleaner than picking an arbitrary real task as the fan-in. It contributes no cost — it is scheduled but has no `execute()` body.

### Transfer operators — they *move* data

Transfer operators encapsulate the source-read + destination-write in one task. They exist in provider packages.

```python
from airflow.providers.amazon.aws.transfers.s3_to_redshift import S3ToRedshiftOperator

copy_to_redshift = S3ToRedshiftOperator(
    task_id="s3_to_redshift",
    schema="public",
    table="orders_fact",
    s3_bucket="my-data-lake",
    s3_key="transformed/orders/dt={{ ds }}/",
    copy_options=["FORMAT AS PARQUET"],
    aws_conn_id="aws_default",
    redshift_conn_id="redshift_prod",
)
```

When to use a transfer operator vs writing two tasks: use the transfer operator when the source and destination are well-supported by providers and the transformation is trivial. Write two tasks (extract + load) when you need to inspect, transform, or validate the data in between — the transfer operator gives you no task in which to do that.

### Sensors — they *wait*

Sensors are operators whose `execute()` method polls a condition repeatedly until it is true (or times out). They share the operator lifecycle — they are tasks with states, retries, and pools. The taxonomy distinction is semantic.

```python
from airflow.sensors.filesystem import FileSensor

wait_for_file = FileSensor(
    task_id="wait_for_input",
    filepath="/data/input/{{ ds }}/orders.csv",
    mode="reschedule",    # frees worker slot between polls
    poke_interval=30,
    timeout=3600,
)
```

> **In interviews:** "We classify operators into action, transfer, and sensor. In practice, every task is still a subclass of `BaseOperator` — the distinction helps you reason about what a task *does*. Transfer operators are the most tempting to misuse: teams reach for `S3ToRedshiftOperator` even when they need a transform in between, then have to add a PythonOperator anyway. We learned to use transfer operators only for straight moves."

---

## 12. TaskFlow API

Introduced in Airflow 2.0, the TaskFlow API replaces boilerplate `PythonOperator` + XCom push/pull with Python decorators. The `@task` decorator wraps a function into a `PythonOperator` and makes XCom passing implicit: **returning a value from one `@task` and passing it as an argument to another is equivalent to push + pull**.

### Classic style vs TaskFlow

```python
# ── Classic (Airflow 1.x / still valid) ────────────────────────────────────
def extract(**context):
    data = {"rows": 5000, "path": "s3://bucket/data.parquet"}
    context["ti"].xcom_push(key="result", value=data)

def transform(**context):
    data = context["ti"].xcom_pull(task_ids="extract_task", key="result")
    print(f"Transforming {data['rows']} rows from {data['path']}")

extract_task = PythonOperator(task_id="extract_task", python_callable=extract)
transform_task = PythonOperator(task_id="transform_task", python_callable=transform)
extract_task >> transform_task


# ── TaskFlow (Airflow 2.0+) ─────────────────────────────────────────────────
from airflow.decorators import dag, task
from datetime import datetime

@dag(dag_id="taskflow_demo", start_date=datetime(2026, 1, 1), schedule="@daily", catchup=False)
def taskflow_pipeline():

    @task
    def extract() -> dict:
        return {"rows": 5000, "path": "s3://bucket/data.parquet"}

    @task
    def transform(data: dict) -> str:
        print(f"Transforming {data['rows']} rows from {data['path']}")
        return data["path"]

    @task
    def load(path: str) -> None:
        print(f"Loading from {path}")

    # XCom push/pull is implicit — return values become arguments
    raw = extract()
    transformed = transform(raw)
    load(transformed)

taskflow_pipeline()
```

### How implicit XCom works

When `transform(raw)` is written, Airflow registers a dependency (`extract >> transform`) and wires up `xcom_pull(task_ids="extract", key="return_value")` automatically before calling the function. The function receives the actual Python object, not the XCom machinery.

The XCom value is still stored in the metadata DB (same as always). The decorator hides the plumbing, not the storage mechanism.

### Mixing TaskFlow and classic operators

You can mix freely. A `@task` result can be passed to a classic operator's `op_args` / `op_kwargs`, and a classic operator's XCom can be pulled manually inside a `@task`.

```python
@dag(...)
def mixed_dag():

    @task
    def get_path() -> str:
        return "s3://bucket/orders/{{ ds }}.parquet"

    bash_step = BashOperator(
        task_id="run_bash",
        bash_command="echo processing file",
    )

    @task
    def final_notify(path: str) -> None:
        print(f"Done with {path}")

    path = get_path()
    path >> bash_step        # declare dependency
    final_notify(path)       # XCom wire for @task
```

### When to prefer TaskFlow vs classic operators

| Situation | Prefer |
|---|---|
| Pure Python logic, data flows naturally between tasks | TaskFlow `@task` |
| Using a provider operator (S3ToRedshiftOperator, etc.) | Classic operator — providers don't ship as `@task` |
| Need `op_kwargs`, `templates_dict`, or `provide_context` customization | Classic `PythonOperator` |
| Team is comfortable with decorators and the DAG is mostly Python | TaskFlow |
| Mixed DAG with many provider operators | Mostly classic with `@task` for glue code |

> **In interviews:** "TaskFlow is syntactic sugar over PythonOperator + XCom. The XCom is still stored in the metadata DB. The benefit is readability — the data flow is expressed as Python function calls, which is easier to reason about. We used it for our ETL glue code and classic operators for anything that came from a provider package."

---

## 13. Branching and Control Flow

### BranchPythonOperator

Returns one or a list of `task_id` strings. All other downstream tasks are marked `skipped`. Dependencies must still be declared — branching only controls which path executes.

```python
from airflow.operators.python import BranchPythonOperator
from airflow.operators.empty import EmptyOperator

def pick_branch(**context):
    env = Variable.get("environment", default_var="dev")
    if env == "prod":
        return "load_to_redshift"       # single task_id string
    return ["run_data_quality", "send_slack_alert"]  # list is also valid

branch = BranchPythonOperator(
    task_id="pick_branch",
    python_callable=pick_branch,
)

load = EmptyOperator(task_id="load_to_redshift")
dq   = EmptyOperator(task_id="run_data_quality")
alert = EmptyOperator(task_id="send_slack_alert")

branch >> [load, dq, alert]
```

### @task.branch (TaskFlow equivalent)

```python
from airflow.decorators import task

@task.branch
def pick_env() -> str:
    return "prod_path" if os.getenv("ENV") == "prod" else "dev_path"

@task
def prod_path(): ...

@task
def dev_path(): ...

chosen = pick_env()
chosen >> [prod_path(), dev_path()]
```

### Trigger rules

Every task has a `trigger_rule` that controls when it becomes eligible to run based on the states of its *direct* upstream tasks. The default is `all_success`.

| Rule | Runs when |
|---|---|
| `all_success` (default) | All direct upstream tasks succeeded |
| `all_failed` | All direct upstream tasks failed |
| `all_done` | All direct upstream tasks are in a terminal state (success, failed, or skipped) |
| `one_success` | At least one direct upstream succeeded (does not wait for others) |
| `one_failed` | At least one direct upstream failed (does not wait for others) |
| `none_failed` | No upstream tasks failed or are in `upstream_failed`; skipped is OK |
| `none_failed_min_one_success` | No upstream failed AND at least one succeeded; handles branch join points |
| `none_skipped` | No upstream tasks were skipped |
| `always` | Run regardless of upstream state |

The most important rule to know beyond the default: **`none_failed_min_one_success`** — used at the join point after a branch where one path was skipped.

```python
join = EmptyOperator(
    task_id="join",
    trigger_rule="none_failed_min_one_success",   # runs after branch even if one path was skipped
)

[branch_a, branch_b] >> join
```

Without this, a `join` task with `all_success` would be marked `upstream_failed` when a branch was skipped, and nothing downstream would run.

### LatestOnlyOperator

Skips all downstream tasks if the DAG Run is not the most recent one. Useful in catchup scenarios: historical backfill runs skip notification tasks that only make sense for today's run.

```python
from airflow.operators.latest_only import LatestOnlyOperator

latest_only = LatestOnlyOperator(task_id="latest_only")
notify = EmptyOperator(task_id="send_daily_report")

latest_only >> notify   # notify only runs for the latest DAG Run
```

> **In interviews:** "Trigger rules are the most common source of subtle DAG bugs after branching. The default `all_success` causes the join task to get `upstream_failed` when a branch was skipped. We always set `trigger_rule='none_failed_min_one_success'` on any task that sits downstream of a branch. `LatestOnlyOperator` is useful when you backfill but don't want 200 Slack notifications firing."

---

## 14. TaskGroups

TaskGroups are a visual and logical grouping of tasks inside a single DAG. They appear as a collapsible group in the Airflow UI (Grid and Graph views) and let you add a prefix to all task IDs inside the group.

**They replaced the deprecated `SubDagOperator`.** SubDag created a child DAG, which had its own DagRun record, its own executor submissions, and edge cases around state propagation. TaskGroups are purely a UI/organisation feature — no separate DagRun, no extra DB overhead.

```python
from airflow.utils.task_group import TaskGroup
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

with DAG(...) as dag:

    start = EmptyOperator(task_id="start")

    with TaskGroup(group_id="extract_group") as extract_group:
        extract_orders = PythonOperator(task_id="orders",  python_callable=get_orders)
        extract_users  = PythonOperator(task_id="users",   python_callable=get_users)
        extract_items  = PythonOperator(task_id="items",   python_callable=get_items)
        # task IDs are: extract_group.orders, extract_group.users, extract_group.items

    with TaskGroup(group_id="transform_group") as transform_group:
        join   = EmptyOperator(task_id="join")
        denorm = PythonOperator(task_id="denormalize", python_callable=denormalize)
        join >> denorm

    end = EmptyOperator(task_id="end")

    start >> extract_group >> transform_group >> end
```

### TaskGroup vs SubDagOperator

| | TaskGroup | SubDagOperator (deprecated) |
|---|---|---|
| Separate DagRun? | No | Yes |
| Separate scheduler overhead? | No | Yes |
| UI grouping? | Yes (collapsible) | Yes (clickable child DAG) |
| State propagation bugs? | No | Yes (known issues) |
| Available since | Airflow 2.0 | Airflow 1.x |
| Recommendation | Use this | Avoid / migrate away |

> **In interviews:** "We moved all SubDagOperator usage to TaskGroups when upgrading to Airflow 2.0. SubDag had a subtle bug where if a child DAG run failed and you cleared it, the parent DAG run didn't always propagate the retry correctly. TaskGroups are zero-overhead — they're just a UI annotation."

---

## 15. Hooks

### What a Hook is

A Hook is a **reusable interface to one external system**. It handles connection setup, authentication, retry logic, and cleanup. It reads its configuration (host, port, credentials) from an Airflow **Connection** by `conn_id`.

The relationship:

```
Connection (metadata DB / Secrets Manager)
    ↓  stored credentials
Hook (Python class)
    ↓  connection handle / client object
Operator (uses the hook inside execute())
```

An operator does *what* to do with the system. A hook handles *how* to connect to it. The same hook can be used in many different operators — or directly inside a `PythonOperator` / `@task`.

### Common hooks

| Hook | Provider package | What it wraps |
|---|---|---|
| `PostgresHook` | `apache-airflow-providers-postgres` | `psycopg2` / libpq |
| `S3Hook` | `apache-airflow-providers-amazon` | `boto3` S3 client |
| `HttpHook` | `apache-airflow-providers-http` | `requests` session |
| `MySqlHook` | `apache-airflow-providers-mysql` | `mysqlclient` |
| `RedshiftSQLHook` | `apache-airflow-providers-amazon` | `redshift_connector` |
| `SnowflakeHook` | `apache-airflow-providers-snowflake` | `snowflake-connector-python` |
| `BigQueryHook` | `apache-airflow-providers-google` | `google-cloud-bigquery` |

### Using a Hook inside a PythonOperator / @task

```python
from airflow.providers.postgres.hooks.postgres import PostgresHook

def check_row_count(**context):
    hook = PostgresHook(postgres_conn_id="postgres_default")

    # get_records returns a list of tuples
    rows = hook.get_records("SELECT COUNT(*) FROM orders WHERE dt = %s", parameters=[context["ds"]])
    count = rows[0][0]
    print(f"Row count for {context['ds']}: {count}")

    if count == 0:
        raise ValueError("No orders found — source data may not be ready")

    return count
```

```python
# With S3Hook
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

def list_files(**context):
    hook = S3Hook(aws_conn_id="aws_default")
    keys = hook.list_keys(bucket_name="my-data-lake", prefix=f"raw/orders/dt={context['ds']}/")
    print(f"Found {len(keys)} files")
    return keys
```

```python
# With HttpHook
from airflow.providers.http.hooks.http import HttpHook

def call_api(**context):
    hook = HttpHook(method="GET", http_conn_id="my_api")
    response = hook.run(endpoint=f"/orders?date={context['ds']}")
    return response.json()["count"]
```

### Hook methods you need to know (PostgresHook)

```python
hook = PostgresHook(postgres_conn_id="postgres_default")

# Execute with no return (INSERT / UPDATE / DDL)
hook.run("INSERT INTO audit_log (event, ts) VALUES (%s, NOW())", parameters=["pipeline_start"])

# Fetch all rows as list of tuples
rows = hook.get_records("SELECT id, name FROM orders LIMIT 10")

# Fetch first row
row = hook.get_first("SELECT MAX(created_at) FROM orders")

# Get a pandas DataFrame
df = hook.get_pandas_df("SELECT * FROM orders WHERE dt = %s", parameters=[ds])

# Raw connection (for transactions / cursors)
conn = hook.get_conn()
cursor = conn.cursor()
```

> **In interviews:** "We never build raw psycopg2 connections in a task. We always use `PostgresHook` — it reads the connection string from the metadata DB or Secrets Manager, handles connection pooling, and lets us rotate credentials without touching the DAG code. The Hook–Connection separation is what makes credentials management clean in Airflow."

---

## 16. Providers Packages

Operators and hooks for external systems do not ship in the core `apache-airflow` package. They live in **provider packages** — separately versioned PyPI packages following the naming convention `apache-airflow-providers-{name}`.

```
apache-airflow-providers-amazon        S3Hook, S3ToRedshiftOperator, S3KeySensorAsync, ...
apache-airflow-providers-postgres      PostgresHook, PostgresOperator
apache-airflow-providers-http          HttpHook, HttpSensor
apache-airflow-providers-google        BigQueryHook, GCSHook, DataprocCreateClusterOperator
apache-airflow-providers-snowflake     SnowflakeHook, SnowflakeOperator
apache-airflow-providers-databricks    DatabricksRunNowOperator, DatabricksSubmitRunOperator
apache-airflow-providers-dbt-cloud     DbtCloudRunJobOperator
apache-airflow-providers-slack         SlackWebhookHook, SlackAPIPostOperator
```

Each provider is versioned independently of Airflow. You can upgrade a provider without upgrading Airflow itself (within compatible bounds).

### MWAA and requirements.txt

MWAA bundles a default set of providers for its Airflow version, but you can pin or upgrade them via `requirements.txt`:

```text
# requirements.txt uploaded to S3 and referenced in MWAA environment
apache-airflow-providers-amazon==8.19.0
apache-airflow-providers-postgres==5.10.2
apache-airflow-providers-snowflake==5.3.1
apache-airflow-providers-http==4.10.1
```

Important MWAA constraint: **do not pin `apache-airflow` itself in requirements.txt** — MWAA manages that. Only pin providers and third-party libraries.

```text
# WRONG — breaks MWAA
apache-airflow==2.8.4

# RIGHT — only providers and libs
apache-airflow-providers-amazon>=8.0.0,<9.0.0
pandas==2.1.4
```

> **In interviews:** "In MWAA you manage providers via `requirements.txt`. We had a breaking change in `apache-airflow-providers-amazon` between 7.x and 8.x — the `S3Hook.list_keys` signature changed. Because providers version independently, we pinned `apache-airflow-providers-amazon==7.4.1` in requirements.txt until we migrated the DAG code."

---

## 17. Custom Operators and Custom Hooks

### When to write a custom operator

Write a custom operator when:
- You have a repetitive pattern across multiple DAGs (e.g. "validate-then-load" that always does the same shape of work).
- The provider doesn't exist or doesn't fit your API.
- You need the task to appear in the UI with a meaningful name and be reusable.

For one-off logic, a `PythonOperator` or `@task` is simpler.

### Subclassing BaseOperator

```python
# plugins/operators/validate_and_load_operator.py
from __future__ import annotations
from airflow.models.baseoperator import BaseOperator
from airflow.utils.context import Context


class ValidateAndLoadOperator(BaseOperator):
    """
    Validates a row count from Postgres then writes a load status to an audit table.
    Accepts Jinja templates on `table` and `partition_date`.
    """

    # Tell Airflow which constructor arguments support Jinja templating
    template_fields = ("table", "partition_date")

    def __init__(
        self,
        table: str,
        partition_date: str,    # accepts {{ ds }} template
        min_rows: int = 1,
        postgres_conn_id: str = "postgres_default",
        **kwargs,               # pass-through to BaseOperator (task_id, retries, etc.)
    ) -> None:
        super().__init__(**kwargs)
        self.table = table
        self.partition_date = partition_date
        self.min_rows = min_rows
        self.postgres_conn_id = postgres_conn_id

    def execute(self, context: Context) -> int:
        """Called by the worker. Must return a JSON-serializable value (auto-XCom-pushed)."""
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        hook = PostgresHook(postgres_conn_id=self.postgres_conn_id)
        rows = hook.get_first(
            f"SELECT COUNT(*) FROM {self.table} WHERE dt = %s",
            parameters=[self.partition_date],
        )
        count = rows[0]
        self.log.info("Table %s dt=%s: %d rows", self.table, self.partition_date, count)

        if count < self.min_rows:
            raise ValueError(
                f"Validation failed: {self.table} dt={self.partition_date} has {count} rows "
                f"(expected >= {self.min_rows})"
            )

        hook.run(
            "INSERT INTO audit_log (table_name, dt, row_count, checked_at) VALUES (%s, %s, %s, NOW())",
            parameters=[self.table, self.partition_date, count],
        )
        return count   # auto-pushed as XCom key="return_value"
```

Usage:

```python
validate = ValidateAndLoadOperator(
    task_id="validate_orders",
    table="orders_raw",
    partition_date="{{ ds }}",   # Jinja-templated — rendered at runtime
    min_rows=100,
    postgres_conn_id="postgres_default",
)
```

### Subclassing BaseHook

```python
# plugins/hooks/weather_api_hook.py
from __future__ import annotations
from airflow.hooks.base import BaseHook
import requests


class WeatherApiHook(BaseHook):
    """
    Wraps a fictional weather REST API.
    Reads base_url and api_key from an Airflow Connection:
      conn_type: http
      host: api.weather.example.com
      password: <api key>    (stored encrypted in Airflow)
    """

    conn_name_attr = "weather_conn_id"           # constructor kwarg name
    default_conn_name = "weather_api_default"    # default conn_id if not specified
    conn_type = "http"
    hook_name = "Weather API"                    # shown in Airflow UI Add Connection dropdown

    def __init__(self, weather_conn_id: str = default_conn_name) -> None:
        super().__init__()
        self.weather_conn_id = weather_conn_id
        self._session: requests.Session | None = None

    def get_conn(self) -> requests.Session:
        if self._session is None:
            conn = self.get_connection(self.weather_conn_id)
            self._session = requests.Session()
            self._session.headers.update({"X-API-Key": conn.password})
            self._base_url = f"https://{conn.host}"
        return self._session

    def get_temperature(self, city: str, date: str) -> float:
        session = self.get_conn()
        resp = session.get(f"{self._base_url}/v1/temperature", params={"city": city, "date": date})
        resp.raise_for_status()
        return resp.json()["celsius"]
```

Usage inside a `@task`:

```python
@task
def fetch_weather(city: str, **context) -> float:
    hook = WeatherApiHook(weather_conn_id="weather_api_default")
    return hook.get_temperature(city=city, date=context["ds"])
```

### The `plugins/` folder and AirflowPlugin

Airflow scans the `plugins/` directory at startup. Any Python file there is importable from tasks. To register a hook, operator, or macro with the Airflow framework (so it appears in the UI), create an `AirflowPlugin` class:

```python
# plugins/my_company_plugin.py
from airflow.plugins_manager import AirflowPlugin
from plugins.operators.validate_and_load_operator import ValidateAndLoadOperator
from plugins.hooks.weather_api_hook import WeatherApiHook


class MyCompanyPlugin(AirflowPlugin):
    name = "my_company_plugin"
    operators = [ValidateAndLoadOperator]
    hooks = [WeatherApiHook]
```

For large teams, shipping custom operators as a proper Python package (a private `apache-airflow-providers-mycompany` wheel) is cleaner — no `plugins/` folder required, installed via `requirements.txt`, versioned independently.

```
plugins/
├── __init__.py
├── hooks/
│   ├── __init__.py
│   └── weather_api_hook.py
└── operators/
    ├── __init__.py
    └── validate_and_load_operator.py
```

> **In interviews:** "We wrote a `ValidateAndLoadOperator` that was used in 30 DAGs. It accepted `table`, `partition_date` (Jinja-templated), and `min_rows`. All the Postgres hook wiring and audit table write was encapsulated. Without it, every DAG had a copy-pasted `PythonOperator` doing the same thing. The key insight: `template_fields` is what makes constructor args Jinja-renderable — if you forget it, `{{ ds }}` is passed as a literal string."

---

## 18. Comparison Table: Operator vs Hook vs Sensor vs Task

| Concept | Base class | Where it runs | Job | Example |
|---|---|---|---|---|
| **Operator** | `BaseOperator` | Worker (execute() called by worker) | Does the actual work of a task | `PythonOperator`, `BashOperator`, `S3ToRedshiftOperator` |
| **Hook** | `BaseHook` | Inside an operator's execute() or a @task function | Manages the connection to an external system | `PostgresHook`, `S3Hook`, `HttpHook` |
| **Sensor** | `BaseSensorOperator` (subclass of BaseOperator) | Worker, or Triggerer if deferrable | Polls until a condition is true | `FileSensor`, `S3KeySensor`, `S3KeySensorAsync` |
| **@task / TaskFlow task** | `_PythonDecoratedOperator` (wraps PythonOperator) | Worker | Pure Python callable; XCom wiring is implicit | Any `@task`-decorated function |
| **Trigger** | `BaseTrigger` | Triggerer (asyncio) | Async condition-watcher for a deferred task | `WaitSecondsAsyncTrigger`, `S3KeyTrigger` |

The takeaway: **operators and sensors ARE tasks** (they become task instances in a DagRun). **Hooks are not tasks** — they are helpers called from within a task. **Triggers are not tasks** — they run inside the Triggerer process and wake up deferred tasks.

---

## 19. Dynamic Task Mapping

Dynamic task mapping (introduced in Airflow 2.3) lets one task definition expand into N mapped task instances at runtime — without writing N separate operator declarations. The count can come from a static list or from an XCom produced earlier in the same DAG Run.

### Why it matters

Before 2.3, generating variable-length fan-out required ugly patterns: a `PythonOperator` that pushed item IDs to XCom, then downstream tasks had to pull a list and loop inside one task (losing parallelism), or you pre-generated tasks in a Python `for` loop at parse time (task count was fixed when the DAG was parsed, not at runtime).

Dynamic mapping decouples parallelism from parse time.

### .expand() — the basic form

```python
from airflow.decorators import dag, task
from datetime import datetime

@dag(dag_id="dynamic_mapping_demo", start_date=datetime(2026, 1, 1),
     schedule=None, catchup=False)
def dynamic_mapping_demo():

    @task
    def get_partitions() -> list[str]:
        # At runtime, discover which partitions need processing
        return ["2026-01-01", "2026-01-02", "2026-01-03"]

    @task
    def process_partition(partition: str) -> int:
        print(f"Processing partition {partition}")
        return len(partition)   # pretend row count

    partitions = get_partitions()
    # .expand() creates one task instance per element in partitions
    results = process_partition.expand(partition=partitions)

dynamic_mapping_demo()
```

What Airflow creates at runtime: three mapped instances of `process_partition` with `map_index` 0, 1, 2. Each runs as an independent task instance — parallel if slots are available.

### .partial().expand() — fixed args + variable args

When some arguments are the same for every mapped instance, use `.partial()` to supply them once:

```python
@task
def load_to_table(partition: str, target_table: str, conn_id: str) -> None:
    print(f"Loading {partition} into {target_table} via {conn_id}")

# target_table and conn_id are fixed; partition expands
load_to_table.partial(
    target_table="orders_fact",
    conn_id="redshift_prod",
).expand(partition=partitions)
```

This also works on classic operators:

```python
from airflow.operators.python import PythonOperator

PythonOperator.partial(
    task_id="process",
    python_callable=my_fn,
    op_kwargs={"target": "prod"},
).expand(op_args=[["2026-01-01"], ["2026-01-02"], ["2026-01-03"]])
```

### expand_kwargs — mapping over a list of dicts

When each instance needs a different combination of arguments, pass a list of dicts:

```python
@task
def run_report(region: str, metric: str) -> None:
    print(f"Running {metric} report for {region}")

configs = [
    {"region": "us-east-1", "metric": "revenue"},
    {"region": "eu-west-1", "metric": "revenue"},
    {"region": "ap-south-1", "metric": "churn"},
]

run_report.expand_kwargs(configs)
```

### Mapping over an XCom result

The list does not have to be static — the upstream `@task` return value works directly:

```python
@task
def get_s3_keys() -> list[str]:
    # discover files at runtime
    import boto3
    s3 = boto3.client("s3")
    pages = s3.get_paginator("list_objects_v2").paginate(
        Bucket="my-bucket", Prefix="raw/orders/"
    )
    return [obj["Key"] for page in pages for obj in page.get("Contents", [])]

@task
def process_file(s3_key: str) -> None:
    print(f"Processing {s3_key}")

keys = get_s3_keys()
process_file.expand(s3_key=keys)
```

Airflow evaluates the XCom value at the time `process_file` is scheduled — not at parse time. The mapped instance count is unknown until `get_s3_keys` succeeds.

### Map index and UI

In the Airflow Grid view, a mapped task appears as a parent row. Expanding it shows one sub-row per mapped instance, each labelled with its `map_index` (0, 1, 2 ...). You can click individual map instances to view logs and state independently.

Access `map_index` inside a task via the context:

```python
@task
def process(item: str, **context) -> None:
    idx = context["task_instance"].map_index
    print(f"Instance {idx} processing {item}")
```

### max_map_length guard rail

```ini
# airflow.cfg / MWAA config override
[core]
max_map_length = 1024   # default; raise if your pipeline fans out wider
```

If the list exceeds `max_map_length`, Airflow raises a `ValueError` and the DAG Run fails. Raise this limit explicitly rather than silently — it exists to prevent runaway fan-out that would hammer the metadata DB.

### Collecting mapped results

The downstream task receives the full list of mapped outputs automatically if you pass the mapped result as an argument:

```python
@task
def summarise(counts: list[int]) -> int:
    total = sum(counts)
    print(f"Total rows: {total}")
    return total

# counts receives [result_of_map_0, result_of_map_1, ...]
summarise(results)
```

Airflow waits for all mapped instances to complete before calling `summarise`. This is called "reduce" in the map-reduce analogy.

> **In interviews:** "Dynamic task mapping replaced a pattern we had of generating tasks in a Python `for` loop at parse time. The problem with parse-time generation is the DAG must be re-deployed to change the fan-out. With `.expand()` over an XCom, the number of mapped instances is determined at runtime — a `get_partitions` task reads S3 and returns the list, and `process_partition` fans out accordingly. We set `max_map_length = 500` because our largest pipeline touches ~400 partitions."

---

## 20. Datasets and Data-Aware Scheduling

### The problem Datasets solve

Cross-DAG dependencies in Airflow <2.4 required `ExternalTaskSensor`: the consumer DAG polls until the producer DAG Run reaches a specific state. This creates tight coupling — the consumer must know the producer's `dag_id`, `task_id`, and schedule. It also consumes a worker slot.

Datasets decouple this: the producer declares what data it writes, the consumer declares what data it needs. Airflow manages the trigger relationship.

### Declaring a Dataset

```python
from airflow import Dataset

# A Dataset is just a URI string wrapped in a class.
# The URI is a logical name — Airflow does not read or write the actual data.
orders_dataset     = Dataset("s3://my-data-lake/orders/")
customers_dataset  = Dataset("s3://my-data-lake/customers/")
```

The URI is a string identifier. Airflow does not validate that the URI points to a real file or enforce a scheme — it is a logical key for the dependency graph.

### Producer DAG — outlets

Mark a task with `outlets=[dataset]` to tell Airflow "when this task completes successfully, it has updated this Dataset":

```python
from airflow import DAG, Dataset
from airflow.operators.python import PythonOperator
from datetime import datetime

orders_dataset = Dataset("s3://my-data-lake/orders/")

with DAG(
    dag_id="orders_producer",
    start_date=datetime(2026, 1, 1),
    schedule="0 6 * * *",
    catchup=False,
) as producer_dag:

    def write_orders(**context):
        # ... actual ETL work ...
        print(f"Written orders for {context['ds']}")

    write_task = PythonOperator(
        task_id="write_orders",
        python_callable=write_orders,
        outlets=[orders_dataset],   # marks the Dataset as updated on success
    )
```

### Consumer DAG — schedule=[Dataset]

```python
from airflow import DAG, Dataset
from airflow.operators.python import PythonOperator
from datetime import datetime

orders_dataset    = Dataset("s3://my-data-lake/orders/")
customers_dataset = Dataset("s3://my-data-lake/customers/")

with DAG(
    dag_id="orders_consumer",
    start_date=datetime(2026, 1, 1),
    # Triggered when BOTH datasets have been updated since the last consumer run
    schedule=[orders_dataset, customers_dataset],
    catchup=False,
) as consumer_dag:

    PythonOperator(task_id="build_report", python_callable=lambda: print("building"))
```

When `schedule` is a list of Datasets, the DAG is triggered once all listed Datasets have been updated (i.e. their producing tasks completed successfully). This is an **AND** condition. There is no built-in OR — for OR logic you need separate consumer DAGs.

### How it replaces ExternalTaskSensor

| Approach | Coupling | Worker slot cost | Requires time alignment |
|---|---|---|---|
| `ExternalTaskSensor` | Tight: consumer knows producer dag_id + task_id + schedule | Yes — holds a slot while polling | Yes — both DAGs must share the same `logical_date` |
| Dataset trigger | Loose: consumer only knows the URI string | No — event-driven, no polling | No — consumer runs when data is ready regardless of schedule |

Use ExternalTaskSensor when you need to wait for a specific DAG Run at a specific `logical_date`. Use Datasets when you want "run after the data is ready" without caring about the producer's schedule.

### Dataset UI

In Airflow 2.4+, the webserver has a **Datasets** view (top nav) showing:
- All declared Datasets and which DAGs produce/consume them.
- The event history: when each Dataset was last updated and by which DAG Run.
- The consumer DAG's "waiting on" status — how many Datasets still need an update before it triggers.

### Airflow 3 note — Assets

Airflow 3 (2025) renames `Dataset` to `Asset`. The import path changes from `from airflow import Dataset` to `from airflow.sdk import Asset`. The semantics are identical. If you see "Asset" in Airflow 3 docs/UI, it is the same concept.

> **In interviews:** "We replaced seven `ExternalTaskSensor` tasks with a Dataset trigger. The producer DAG marks its final write task with `outlets=[orders_dataset]`. The consumer DAG sets `schedule=[orders_dataset]`. No more polling, no worker slot consumption, no fragile `execution_date` alignment. The Datasets view in the UI gives us a clear lineage graph. The one trade-off: Dataset triggers don't pass a `logical_date` from the producer — the consumer gets the trigger time as its `logical_date`, so we track provenance via XCom instead."

---

## 21. Idempotency, Catchup, and Backfill Patterns

### Idempotency

An idempotent task produces the **same result** when run multiple times for the same `logical_date`. It is safe to clear and re-run without manual cleanup.

#### Why idempotency matters

- Backfills re-run every day in the range. If your task appends, you get duplicate rows.
- Retries run the same `execute()` again. If your task already wrote partial data, a retry must handle that gracefully.
- Task clears (human or automated) reset state to `none`. The task will run again.

#### Patterns for idempotent loads

**Partition overwrite (Hive/S3/BigQuery)**

```python
# Overwrite the specific date partition — re-running is safe
@task
def write_partition(ds: str) -> None:
    spark.sql(f"""
        INSERT OVERWRITE TABLE orders_fact
        PARTITION (dt = '{ds}')
        SELECT * FROM orders_staging WHERE dt = '{ds}'
    """)
```

**DELETE + INSERT (RDBMS)**

```python
@task
def upsert_daily(ds: str) -> None:
    hook = PostgresHook(postgres_conn_id="postgres_default")
    # idempotent: delete-then-insert is safe to repeat
    hook.run("DELETE FROM orders_daily WHERE dt = %s", parameters=[ds])
    hook.run("INSERT INTO orders_daily SELECT * FROM stg_orders WHERE dt = %s", parameters=[ds])
```

**MERGE / UPSERT (Redshift, BigQuery, Snowflake)**

```sql
-- Redshift MERGE (idempotent by primary key)
MERGE INTO orders_fact USING stg_orders
  ON orders_fact.order_id = stg_orders.order_id
  AND orders_fact.dt = '{{ ds }}'
WHEN MATCHED THEN UPDATE SET ...
WHEN NOT MATCHED THEN INSERT ...;
```

**Use `logical_date`, not `datetime.now()`**

```python
# WRONG — not idempotent; result changes on each re-run
@task
def write_audit() -> None:
    hook.run("INSERT INTO audit VALUES (NOW())")

# RIGHT — deterministic; same result regardless of when you run it
@task
def write_audit(ds: str) -> None:
    hook.run("INSERT INTO audit VALUES (%s)", parameters=[ds])
```

### Catchup and the data interval mental model

`catchup=True` (default) tells Airflow: "for every interval between `start_date` and now that doesn't have a DAG Run, create one." This is intentional backfilling behaviour.

`catchup=False` tells Airflow: "only create runs from now forward; ignore the gap between `start_date` and today."

```python
with DAG(
    dag_id="orders_pipeline",
    start_date=datetime(2024, 1, 1),   # DAG activated in 2026
    schedule="@daily",
    catchup=False,   # without this: ~730 daily runs created on activation
) as dag:
    ...
```

**Data interval mental model:**

```
schedule="@daily", start_date=2026-01-01

Run created at 2026-01-02 00:00 UTC:
  logical_date        = 2026-01-01 00:00   ← data interval START
  data_interval_start = 2026-01-01 00:00
  data_interval_end   = 2026-01-02 00:00   ← data interval END
  → "process data that arrived on 2026-01-01"

Run created at 2026-01-03 00:00 UTC:
  logical_date = 2026-01-02, data_interval_end = 2026-01-03
  → "process data that arrived on 2026-01-02"
```

Your task should use `{{ ds }}` (= `logical_date`) as the partition key, not wall-clock time. This is what makes tasks idempotent across runs and backfills.

### max_active_runs and concurrency during backfill

```python
with DAG(
    ...,
    max_active_runs=5,        # at most 5 DAG Runs running simultaneously
    max_active_tasks=20,      # at most 20 task instances across all runs of this DAG
) as dag:
```

During a backfill of 100 days with `max_active_runs=5`, Airflow creates all 100 DAG Runs but only allows 5 to be `running` at once. The rest queue up as the running ones complete. This prevents a backfill from consuming all cluster resources.

### Running a backfill via CLI

```bash
# Basic backfill — creates and runs DAG Runs for each date in the range
airflow dags backfill \
  --start-date 2026-01-01 \
  --end-date   2026-03-31 \
  orders_pipeline

# Dry run — show which runs would be created without executing
airflow dags backfill \
  --start-date 2026-01-01 \
  --end-date   2026-03-31 \
  --dry-run \
  orders_pipeline

# Run only specific tasks (useful for partial re-runs)
airflow dags backfill \
  --start-date 2026-02-01 \
  --end-date   2026-02-28 \
  --task-regex "^load_.*" \
  orders_pipeline
```

The backfill command runs in the foreground in the same process — it is not submitted to the scheduler. It uses the configured executor. For large backfills, run it in a screen/tmux session or a dedicated pod.

> **In interviews:** "Idempotency is non-negotiable for us. Every task either does a partition overwrite, a DELETE+INSERT, or a MERGE. We always use `{{ ds }}` as the partition key — never `NOW()`. When we had a data quality incident and needed to re-process three weeks of data, we ran `airflow dags backfill -s 2026-03-01 -e 2026-03-21` and the pipeline re-ran cleanly without manual cleanup because every task was idempotent."

---

## 22. Sensors Deep Dive

### What a sensor is at the code level

A sensor is a subclass of `BaseSensorOperator` (which subclasses `BaseOperator`). The key method is `poke(self, context) -> bool`. The sensor framework calls `poke()` repeatedly until it returns `True` (success) or `timeout` is exceeded (raises `AirflowSensorTimeout`).

```python
from airflow.sensors.base import BaseSensorOperator

class MyFileSensor(BaseSensorOperator):
    def __init__(self, filepath: str, **kwargs):
        super().__init__(**kwargs)
        self.filepath = filepath

    def poke(self, context) -> bool:
        import os
        found = os.path.exists(self.filepath)
        self.log.info("File %s exists: %s", self.filepath, found)
        return found
```

### poke mode vs reschedule mode

The `mode` parameter on `BaseSensorOperator` controls how the sensor waits:

| | poke mode | reschedule mode |
|---|---|---|
| Worker slot held? | Yes — continuously | No — released between polls |
| Task state while waiting | `running` | alternates `running` → `up_for_reschedule` |
| Scheduler overhead | Low (one task instance) | Higher (re-schedules each poll cycle) |
| Good for | Short waits (seconds to a few minutes) | Long waits (hours); many concurrent sensors |
| Config | `mode="poke"` (default) | `mode="reschedule"` |

```python
from airflow.sensors.filesystem import FileSensor

# poke mode (default) — holds worker slot the entire time
wait_poke = FileSensor(
    task_id="wait_poke",
    filepath="/data/input/{{ ds }}/file.csv",
    poke_interval=30,      # poll every 30 seconds
    timeout=3600,          # fail after 1 hour
    mode="poke",
)

# reschedule mode — releases slot between polls
wait_reschedule = FileSensor(
    task_id="wait_reschedule",
    filepath="/data/input/{{ ds }}/file.csv",
    poke_interval=300,     # poll every 5 minutes
    timeout=7200,          # fail after 2 hours
    mode="reschedule",
)
```

### Key parameters

```python
FileSensor(
    task_id="...",
    poke_interval=60,          # seconds between poke() calls
    timeout=4 * 3600,          # seconds before AirflowSensorTimeout; default is 7 days
    soft_fail=False,           # if True, timeout marks task skipped instead of failed
    exponential_backoff=True,  # doubles wait time between polls (reschedule mode only)
    max_wait=timedelta(hours=1), # caps exponential backoff growth
    mode="reschedule",
    silent_fail=False,         # if True, poke exceptions are logged but not re-raised
)
```

**timeout default is 7 days** — an easy footgun. If you forget to set `timeout`, a sensor that never finds its condition will sit quietly for a week.

### Deferrable sensors vs reschedule mode

Both free the worker slot. The difference:

| | reschedule mode | deferrable (async) sensor |
|---|---|---|
| Mechanism | Scheduler re-queues the task each poll interval | Triggerer event loop checks condition asynchronously |
| Worker slot between polls | Free | Free |
| Scheduler DB writes per poll | Yes (task state update each cycle) | No (single state change to `deferred`) |
| Requires Triggerer process | No | Yes |
| Preferred for | General sensors; simple setups | High-frequency polling of many concurrent sensors |

```python
# Deferrable S3 sensor from the amazon provider
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensorAsync

wait_async = S3KeySensorAsync(
    task_id="wait_for_s3_file",
    bucket_name="my-data-lake",
    bucket_key="raw/orders/{{ ds }}/",
    wildcard_match=True,
    aws_conn_id="aws_default",
    poke_interval=60,
    timeout=4 * 3600,
)
```

### Smart sensors — removed

Smart sensors (batched sensor polling) were an experimental Airflow 2.0–2.2 feature. They were removed in Airflow 2.7. Do not reference them. The modern equivalents are reschedule mode and deferrable sensors.

> **In interviews:** "We had 50 S3KeySensors with `mode='poke'` and an 8-hour timeout. On a busy day, 30 of them were blocking worker slots simultaneously. We migrated to `mode='reschedule'` first — immediate relief, no Triggerer required. Later we moved the most critical sensors to `S3KeySensorAsync` (deferrable) because the scheduler DB overhead of 30 sensors each making a state write every 5 minutes was noticeable. Rule of thumb: short wait → poke, long wait → reschedule, many concurrent long waits → deferrable."

---

## 23. Testing and Local Validation

### Why DAG testing matters

Airflow parses DAG files on every scheduler loop. An import error in a DAG file causes the scheduler to log parse errors and skip that DAG — silently, from the perspective of anyone watching the UI. CI must catch import errors before deployment.

### dag.test() — in-process DAG run

`dag.test()` runs the entire DAG (or a subset) in a single Python process with no workers, no metadata DB writes, and no external service calls (unless your tasks actually make them).

```python
# At the bottom of your DAG file, or in a separate test script
if __name__ == "__main__":
    dag.test()
```

```bash
# Run from the CLI
python dags/orders_pipeline.py
```

This is the fastest feedback loop. It catches:
- Import errors
- Task dependency cycles (Airflow raises `AirflowDagCycleException` at parse time)
- Obvious runtime errors in task logic

It does NOT catch connection errors (unless you have real connections configured) or XCom type mismatches between tasks.

### airflow tasks test — single task, CLI

Runs one task instance locally. Writes logs to stdout. Does NOT update the metadata DB state.

```bash
# Run extract_orders for logical_date 2026-01-15
docker compose exec scheduler \
  airflow tasks test orders_pipeline extract_orders 2026-01-15
```

Use this when you want to test one task in isolation without triggering the whole DAG. Useful for debugging a failing task with a real connection in your local Airflow environment.

### airflow dags test — whole DAG, CLI

Runs the whole DAG for a given `logical_date` in the CLI process. Similar to `dag.test()` but invoked as a command rather than Python.

```bash
docker compose exec scheduler \
  airflow dags test orders_pipeline 2026-01-15
```

### Catching import errors in CI

```bash
# Check all DAG files for import errors before deploying
python -c "
import os, importlib.util, sys

dag_dir = 'dags'
errors = []
for fname in os.listdir(dag_dir):
    if fname.endswith('.py'):
        spec = importlib.util.spec_from_file_location(fname, os.path.join(dag_dir, fname))
        mod = importlib.util.module_from_spec(spec)
        try:
            spec.loader.exec_module(mod)
        except Exception as e:
            errors.append((fname, str(e)))

if errors:
    for fname, err in errors:
        print(f'IMPORT ERROR in {fname}: {err}')
    sys.exit(1)
print('All DAGs imported successfully')
"
```

Or with `pytest`:

```bash
airflow dags list-import-errors   # shows any files the scheduler failed to parse
```

### pytest patterns for DAG validation

These tests catch real problems without running any task logic:

```python
# tests/test_dag_integrity.py
import pytest
import importlib.util
import os
from airflow.models import DagBag

DAG_DIR = os.path.join(os.path.dirname(__file__), "..", "dags")

@pytest.fixture(scope="session")
def dagbag():
    return DagBag(dag_folder=DAG_DIR, include_examples=False)

def test_no_import_errors(dagbag):
    """Fail immediately if any DAG file has an import error."""
    assert dagbag.import_errors == {}, \
        f"DAG import errors: {dagbag.import_errors}"

def test_dag_count(dagbag):
    """Guard against accidentally deleting or skipping DAGs."""
    assert len(dagbag.dags) >= 3, f"Expected at least 3 DAGs, found {len(dagbag.dags)}"

@pytest.mark.parametrize("dag_id", ["orders_pipeline", "sensor_and_deferrable_demo"])
def test_dag_has_tasks(dagbag, dag_id):
    dag = dagbag.get_dag(dag_id)
    assert dag is not None, f"DAG {dag_id} not found"
    assert len(dag.tasks) > 0, f"DAG {dag_id} has no tasks"

def test_no_cycles(dagbag):
    """DagBag raises on cycles at load time, but we assert explicitly for clear messages."""
    for dag_id, dag in dagbag.dags.items():
        assert not dag.test_cycle(), f"DAG {dag_id} has a cycle"

def test_catchup_false(dagbag):
    """Enforce team convention: no DAG with catchup=True unless explicitly excepted."""
    excepted = {"historical_backfill_dag"}  # intentional exceptions
    for dag_id, dag in dagbag.dags.items():
        if dag_id not in excepted:
            assert not dag.catchup, f"DAG {dag_id} has catchup=True (set catchup=False or add to exceptions)"
```

### CI tip: fast DAG validation

Add a job in your CI pipeline (GitHub Actions, GitLab CI) that:
1. Installs `apache-airflow` + providers (use a constraints file or cached layer).
2. Runs `pytest tests/test_dag_integrity.py` — catches import errors, cycles, and convention violations.
3. Optionally runs `airflow dags test <dag_id> <date>` for a smoke-test on key DAGs.

This runs in under 60 seconds for most DAG collections and catches the most common deployment mistakes before they reach the scheduler.

> **In interviews:** "Our CI runs three checks on every PR: `pytest tests/test_dag_integrity.py` for import errors and cycles, a custom check that all DAGs have `catchup=False` or are on an explicit whitelist, and `airflow dags test orders_pipeline 2026-01-01` as a smoke test. These three checks have caught every broken deployment we would have had. The `DagBag` import-error check is the most valuable — an import error in production silently drops the DAG from the scheduler's view."

---

## 24. Production Troubleshooting

### Symptom → Cause → Fix reference table

| Symptom | Likely cause | Fix |
|---|---|---|
| Tasks stuck in `queued` indefinitely | Pool slots exhausted; or executor parallelism cap reached | Check pool slot count (`airflow pools list`); check `core.parallelism`; kill/clear stuck tasks consuming slots |
| Tasks stuck in `running` but worker is idle | Zombie task — worker died; heartbeat not updated | Scheduler marks zombie after `scheduler.zombie_task_threshold` (default 300s); clear the task instance to reset |
| Scheduler not creating new DAG Runs | DAG is paused; or `max_active_runs` reached for that DAG | Unpause DAG in UI; check `max_active_runs` setting; check for stuck `running` DAG Runs that prevent new ones |
| DAG file parse errors | Python syntax error, missing import, circular import in the file | `airflow dags list-import-errors`; fix the Python error; redeploy |
| Scheduler is slow / high CPU | Too many DAG files; each file takes > 1s to parse | Move utility code to a shared module (not a DAG file); increase `min_file_process_interval`; reduce top-level code in DAG files |
| "Task is already running" in logs | Duplicate task submission (scheduler double-queued) | Usually resolves on next heartbeat; root cause is often high scheduler load — increase scheduler resources |
| XCom backend error | XCom value too large for the DB column | Use S3 XCom backend; reduce XCom payload to just the path/key |
| Sensor timing out unexpectedly | `timeout` defaulted to 7 days but something else failed upstream | Check upstream data; set explicit `timeout` on all sensors; use `soft_fail=True` if timeout should not fail the pipeline |
| Tasks fail with "permission denied" on MWAA | IAM role missing a permission | Check CloudWatch logs; add the required IAM action to the MWAA execution role |
| Consumer Dataset DAG not triggering | Producer task does not have `outlets` set; or producer DAG Run failed | Verify `outlets=[dataset]` on the correct task; check producer DAG Run state in UI |

### Stuck / queued tasks — the decision tree

```
Task stuck in 'queued'?
  ├─ Is the pool exhausted?
  │    └─ airflow pools list  →  increase slots or add pool
  ├─ Is core.parallelism reached?
  │    └─ check running task count vs parallelism value; raise parallelism or clear blocking tasks
  ├─ Is max_active_tasks for the DAG reached?
  │    └─ raise max_active_tasks on the DAG definition
  └─ Is the executor broken?
       └─ CeleryExecutor: check broker connectivity (redis-cli ping)
          KubernetesExecutor: check pod events (kubectl get events -n airflow)
```

### Zombie tasks

A zombie task is a `running` task whose worker process died without sending a completion signal to the metadata DB. The scheduler detects zombies by comparing the `latest_heartbeat` on a task instance against the current time. If the gap exceeds `scheduler.zombie_task_threshold` (default 300 seconds), the scheduler marks it `failed`.

```bash
# Manual zombie hunt
airflow tasks states-for-dag-run orders_pipeline <run_id>
# Look for 'running' tasks that haven't progressed in >5 minutes

# Clear a zombie task (resets to 'none' for re-scheduling)
airflow tasks clear -t extract_orders -s 2026-01-15 -e 2026-01-15 orders_pipeline
```

Common causes of zombies: OOM-killed worker pods (KubernetesExecutor), Celery worker process crashing, network partition between worker and metadata DB.

### Scheduler lag and slow DAG parsing

The scheduler re-parses every DAG file on `min_file_process_interval` (default 30s). If parsing takes longer than this interval, you get scheduler lag.

Symptoms: DAG Runs created later than expected; "DAG file processing time" metric elevated.

Fixes:
- Move all imports inside functions or `execute()` methods — do not import heavy libraries at module top level.
- Do not call `Variable.get()` or `BaseHook.get_connection()` at module level — these hit the DB every parse cycle.
- Split large DAG files — 500 tasks in one file is slower than 5 files of 100 tasks.
- Increase `scheduler.parsing_processes` (default 2) to parse files in parallel.
- Increase `min_file_process_interval` to reduce parse frequency if DAGs change rarely.

### Key parallelism config knobs

```ini
[core]
parallelism = 32               # global max concurrent task instances (all DAGs, all pools)
max_active_tasks_per_dag = 16  # default per-DAG concurrent task cap

[scheduler]
max_tis_per_query = 512        # how many task instances the scheduler evaluates per loop
parsing_processes = 2          # parallel DAG file parsers
zombie_task_threshold = 300    # seconds before a running task with no heartbeat is a zombie
min_file_process_interval = 30 # seconds between re-parsing a DAG file
```

On the DAG:
```python
with DAG(
    ...,
    max_active_runs=10,        # concurrent DAG Runs for this DAG
    max_active_tasks=20,       # concurrent task instances across all runs of this DAG
    concurrency=20,            # older alias for max_active_tasks (still works)
) as dag:
```

### Clearing and re-running

```bash
# Clear a single task instance (UI or CLI)
airflow tasks clear \
  -t extract_orders \
  -s 2026-01-15 -e 2026-01-15 \
  orders_pipeline

# Clear a task and all its downstream tasks
airflow tasks clear \
  -t extract_orders \
  --downstream \
  -s 2026-01-15 -e 2026-01-15 \
  orders_pipeline

# Clear an entire DAG Run (all tasks for that date)
airflow dags clear \
  -s 2026-01-15 -e 2026-01-15 \
  orders_pipeline

# Re-run a failed DAG Run from the UI: Grid → click the run → Clear
```

Clearing resets the task instance state to `none`. The scheduler picks it up again on the next heartbeat. You do not need to restart any services.

> **In interviews:** "We had a production incident where 40 tasks were stuck in `queued` and no new tasks were starting. The root cause was a pool exhaustion — a previous run's tasks had been manually killed at the OS level (zombie tasks), so they still held pool slots in the DB but weren't running. We cleared the zombie task instances via `airflow tasks clear`, which freed the pool slots, and the queued tasks started immediately. The fix: we added alerting on `pool_open_slots < 2` to catch this earlier."

---

## 25. CLI Cheat Sheet

These are the commands worth memorising for interviews and for on-call work. Each is shown in the `docker compose exec scheduler` form used in the local dev stack.

### DAG commands

```bash
# List all DAGs (paused + active)
airflow dags list

# Show import errors (critical for debugging broken DAG files)
airflow dags list-import-errors

# Trigger a DAG Run manually for a specific logical_date
airflow dags trigger -e 2026-01-15 orders_pipeline

# Unpause a DAG (so the scheduler creates runs automatically)
airflow dags unpause orders_pipeline

# Pause a DAG (stops new runs; does not kill running ones)
airflow dags pause orders_pipeline

# Run a DAG locally (no workers, no DB state writes) — fast smoke test
airflow dags test orders_pipeline 2026-01-15

# Backfill a date range
airflow dags backfill \
  --start-date 2026-01-01 \
  --end-date   2026-01-31 \
  orders_pipeline

# List recent runs for a DAG
airflow dags list-runs -d orders_pipeline
```

### Task commands

```bash
# Run a single task locally (no DB state writes, logs to stdout)
airflow tasks test orders_pipeline extract_orders 2026-01-15

# Check the state of a task instance
airflow tasks state orders_pipeline extract_orders 2026-01-15

# Show state of all tasks in a specific DAG Run
airflow tasks states-for-dag-run orders_pipeline <run_id>

# Clear a task instance (resets to 'none' for re-run)
airflow tasks clear \
  -t extract_orders \
  -s 2026-01-15 -e 2026-01-15 \
  orders_pipeline

# Clear task + all downstream tasks
airflow tasks clear -t extract_orders --downstream \
  -s 2026-01-15 -e 2026-01-15 orders_pipeline
```

### Database commands

```bash
# Apply schema migrations (after upgrading Airflow version)
airflow db migrate

# Check DB connectivity
airflow db check

# (Dev only) Reset the DB — DESTRUCTIVE, wipes all runs and task instances
airflow db reset
```

### Connection commands

```bash
# Add a connection
airflow connections add my_redshift \
  --conn-type redshift \
  --conn-host my-cluster.us-east-1.redshift.amazonaws.com \
  --conn-port 5439 \
  --conn-login airflow_user \
  --conn-password secret \
  --conn-schema analytics

# Get a connection (shows masked password)
airflow connections get my_redshift

# List all connections
airflow connections list

# Delete a connection
airflow connections delete my_redshift

# Export all connections to a file (useful for migration)
airflow connections export connections.json
```

### Variable commands

```bash
# Set a variable
airflow variables set environment production

# Get a variable
airflow variables get environment

# Set a JSON variable
airflow variables set pipeline_config '{"batch_size": 1000, "timeout": 3600}'

# List all variables
airflow variables list

# Import variables from a JSON file
airflow variables import vars.json

# Export variables to a JSON file
airflow variables export vars.json
```

### Pool commands

```bash
# List pools and their slot usage
airflow pools list

# Create or update a pool
airflow pools set redshift_pool 5 "Max 5 concurrent Redshift tasks"

# Delete a pool
airflow pools delete redshift_pool
```

> **In interviews:** "The commands I reach for most on-call: `airflow dags list-import-errors` to check if a deployment broke a DAG file, `airflow tasks states-for-dag-run` to diagnose a stuck run, and `airflow tasks clear` to reset a zombie task. `airflow db migrate` is the first command after every Airflow version upgrade."

---

## 26. Airflow 2 vs Airflow 3 (2025)

Airflow 3.0 was released in 2025. The core programming model is the same — DAGs, tasks, operators, hooks — but several internal and naming changes are worth knowing if you are asked about currency.

### What changed at a high level

| Area | Airflow 2.x | Airflow 3.0 |
|---|---|---|
| **Datasets** | `from airflow import Dataset` | Renamed to **Asset**: `from airflow.sdk import Asset`; same semantics |
| **Scheduler / UI** | Flask-based webserver; scheduler in a single process per HA pair | New **Task Execution API**: tasks communicate with the scheduler via an HTTP API rather than direct DB writes from workers; enables remote execution environments |
| **UI** | Flask + FAB (Flask App Builder) | Rebuilt UI (React-based, separate from the Flask server) |
| **DAG authoring** | `from airflow import DAG`; `@dag` / `@task` decorators | `from airflow.sdk import DAG, asset, task` — a new `airflow.sdk` namespace for the stable authoring surface |
| **Backcompat** | — | Airflow 3 ships a compatibility shim for `from airflow import DAG`; existing DAGs largely continue to work |
| **SubDagOperator** | Deprecated | Fully removed |
| **Smart sensors** | Removed in 2.7 | Gone |
| **`execution_date`** | Deprecated alias in 2.2 | Removed in 3.0; use `logical_date` |
| **`schedule_interval`** | Deprecated in 2.4 | Removed in 3.0; use `schedule` |
| **XCom** | Stored in metadata DB (or custom backend) | Same model; custom backends encouraged for large payloads |

### Task Execution API — what it means practically

In Airflow 2, workers write task state directly to the metadata DB using SQLAlchemy. In Airflow 3, workers call a lightweight HTTP API on the scheduler to report state. This:
- Decouples workers from the DB (workers no longer need a direct DB connection).
- Enables execution environments that can't have DB access (e.g. isolated Kubernetes pods, edge nodes).
- Makes it easier to swap the metadata DB backend in future.

For most DAG authors, this is invisible — the DAG code and operator API do not change.

### Should you use Airflow 3 today?

As of mid-2025, Airflow 3.0 is GA but the provider ecosystem (especially MWAA) lags by several months. Check whether your managed service (MWAA, Astronomer, Cloud Composer) supports 3.0 before adopting it. The interview-relevant topics (dynamic mapping, Datasets/Assets, executors, sensors, testing) are unchanged.

> **In interviews:** "I am aware of Airflow 3's Asset rename and the Task Execution API, but our MWAA environment is on 2.8.x. The authoring patterns — `@task`, `.expand()`, `outlets`, `schedule=[Asset(...)]` — are the same in both versions. I would adopt 3.0 once MWAA supports it and the provider constraints are stable."

---

## 27. The Airflow UI: Admin, Browse, and Security Menus

Interviewers probe this to check you've actually *operated* Airflow, not just authored DAGs. The webserver (Flask-AppBuilder) groups admin surface under three top-nav menus: **Admin**, **Browse**, and **Security**.

### Admin menu — configuration & introspection

| Tab | What it is | Backing store / notes |
|---|---|---|
| **Variables** | Key/value runtime config (scalar or JSON), read via `Variable.get(key, deserialize_json=True)`. | `variable` table, value **Fernet-encrypted**. Values are **masked** in UI/logs when the key matches `secret`/`password`/`api_key`/`token` (`hide_sensitive_var_conn_fields=True`). |
| **Connections** | Named credentials for external systems (`conn_id`, host, login, password, extra). | `connection` table, Fernet-encrypted. A **secrets backend** (Secrets Manager) is checked *before* the DB — see §9/§10. |
| **Configurations** | Read-only dump of the effective `airflow.cfg` / `AIRFLOW__*` env overrides. | Hidden unless `webserver.expose_config = True` (off by default — it can leak secrets). |
| **Providers** | List of installed provider packages + versions. | Reflects the image's `apache-airflow-providers-*`. First stop when an operator import fails ("is the provider even installed?"). |
| **Plugins** | Registered `AirflowPlugin`s (custom hooks/operators/macros/menu links). | Populated from the `plugins/` folder. Confirms your custom operator/hook was discovered. |
| **Pools** | Concurrency-capping slot buckets; tasks set `pool=` / `pool_slots=`. | `slot_pool` table. `default_pool` = 128 slots. A task assigned to a **missing** pool sits `queued` forever. |
| **XComs** | Browse raw cross-task values by dag/task/key/run. | `xcom` table. Debug "why did the downstream get None?". |
| **Datasets** (2.4+; "Assets" in 3.0) | Dataset URIs, their producers/consumers, and update event history. | Drives data-aware scheduling (§20). |

### Browse menu — run history & audit

DAG Runs, Task Instances, Jobs, **Audit Log** (who triggered/paused/cleared what — note: it lives under **Browse**, not Security), SLA Misses, Task Reschedules, Triggers (active deferred triggers held by the Triggerer). This is where you clear/mark-state in bulk and trace operational history.

### Security menu — RBAC (Flask-AppBuilder)

Airflow's authorization is **role-based**. A **role** is a bag of **permissions**, and each permission is an `(action, resource)` pair.

| Security tab | Meaning |
|---|---|
| **List Users** | Accounts + their assigned role(s). |
| **List Roles** | Roles and the permissions each grants. |
| **Actions** | The verbs: `can_read`, `can_edit`, `can_create`, `can_delete`, `menu_access`. |
| **Resources** | The objects: `DAGs`, `DAG Runs`, `Connections`, `Variables`, `Pools`, individual `DAG:<dag_id>`, menu items, etc. |
| **Permissions** | The `(action, resource)` pairings that get attached to roles, e.g. `can_read` on `DAG:01_orders_pipeline`. |

**Default roles (least → most):**
- **Public** — unauthenticated; no access by default.
- **Viewer** — read-only (see DAGs, runs, logs). Cannot trigger.
- **User** — Viewer + can trigger/clear/pause DAGs.
- **Op** — User + manage Connections, Variables, Pools, Config.
- **Admin** — everything, including the Security menu itself.

**DAG-level access control:** scope a role to specific DAGs with `access_control` in the DAG definition, so a team sees only its own DAGs:
```python
DAG(dag_id="finance_orders",
    access_control={"finance_team": {"can_read", "can_edit"}})
```

**Auth backends** (who a user *is*, configured in `airflow.cfg` `[webserver] auth_backend` / FAB `webserver_config.py`): built-in DB auth, LDAP, OAuth (Google/Okta/etc.), or Kerberos. In **MWAA** you don't touch this — access is **IAM-based**: `airflow:CreateWebLoginToken` maps IAM principals to Airflow roles via the environment's config.

### Interview soundbites

- *"How do you stop analysts from triggering prod DAGs but let them view?"* → give them the **Viewer** role (read-only); triggering needs `can_edit`/`can_create` on the DAG resource, which Viewer lacks. For per-team isolation use DAG-level `access_control` + a custom role.
- *"Where are Connection passwords stored and are they safe?"* → `connection` table, **Fernet-encrypted** at rest; but plaintext-visible to anyone with Op/Admin. For real secrets use a **secrets backend** (Secrets Manager) so nothing sensitive lives in the metadata DB or the Connections UI.
- *"Variables vs Connections vs params vs conf?"* → **Connections** = credentials/endpoints; **Variables** = global runtime config (all DAGs); **params** = per-DAG declared inputs with a UI form; **`dag_run.conf`** = the JSON supplied for one specific run.
- *"Config tab is empty."* → `expose_config` is `False` by default (security); flip it only in trusted environments.

---

## Scenarios

### Scenario 1: High-concurrency sensor problem

**Problem:** A pipeline has 40 S3KeySensors waiting for upstream files to land. Each sensor has a `timeout=6h`. With CeleryExecutor and 32 worker slots, 32 sensors occupy all slots. 8 are permanently queued. The actual processing tasks starve.

**Diagnosis:** State view shows 32 tasks in `running` state — all sensors. Processing tasks are stuck in `queued`. Pool utilisation is 100%.

**Fix:**
1. Switch all S3KeySensors to `S3KeySensorAsync` (deferrable). State drops from `running` to `deferred` — frees worker slots.
2. Add a pool `sensor_pool` with 10 slots if you still want to cap sensor count.
3. Alternatively: set `mode="reschedule"` on classic sensors — they release the slot between poll intervals (state → `up_for_reschedule`).

**Result:** 40 sensors in `deferred` state, 0 worker slots used. Processing tasks get all 32 slots.

### Scenario 2: MWAA credentials leak audit

**Problem:** A security audit finds DB passwords stored in plaintext in the Airflow Connections UI (metadata DB). Requirement: credentials must be in Secrets Manager, rotated quarterly.

**Steps:**
1. Create secrets in AWS Secrets Manager:
   ```
   airflow/connections/redshift_prod  →  {"conn_type":"redshift","host":"...","password":"..."}
   airflow/connections/snowflake_prod →  redshift://user:pass@host:5439/db
   ```
2. Add IAM policy to MWAA execution role: `secretsmanager:GetSecretValue` on `arn:...:airflow/*`.
3. In MWAA console → Configuration overrides:
   ```
   secrets.backend = airflow.providers.amazon.aws.secrets.secrets_manager.SecretsManagerBackend
   secrets.backend_kwargs = {"connections_prefix":"airflow/connections","variables_prefix":"airflow/variables","profile_name":null}
   ```
4. Delete old connections from Airflow UI.
5. Test: `airflow connections get redshift_prod` — should return the secret from Secrets Manager.
6. For rotation: update the Secrets Manager secret — no Airflow restart needed. Airflow fetches fresh on each connection lookup.

### Scenario 3: Backfill 18 months with idempotent daily partitions

**Problem:** New orders analytics DAG. Need to backfill 2024-01-01 → 2025-06-30 (18 months = 547 days). Can't run all 547 at once — cluster will OOM.

**Design:**
- Set `catchup=False` on the production DAG (future runs only).
- Run backfill via CLI in monthly batches:
  ```bash
  airflow dags backfill -s 2024-01-01 -e 2024-01-31 orders_pipeline
  airflow dags backfill -s 2024-02-01 -e 2024-02-28 orders_pipeline
  # ... etc
  ```
- Each daily run does `INSERT OVERWRITE PARTITION (dt='{{ ds }}')` — idempotent, safe to re-run.
- Set `max_active_runs=5` on the DAG to limit concurrent backfill runs.
- Monitor the metadata DB — `SELECT count(*) FROM dag_run WHERE state='running'` should not exceed 5.

---

## Q&A

**Q: What is the difference between `logical_date` and `execution_date`?**
A: They are the same thing. `execution_date` was the old name (Airflow <2.2). Airflow 2.2 renamed it `logical_date` because the old name was confusing — the date represents when the data interval *starts*, not when the task *runs*.

**Q: XCom size limit — what is it?**
A: No hard limit in core Airflow by default — but XComs are stored in the metadata DB, so size is bounded by the backend column type (and some backends do cap it, e.g. older MySQL `BLOB` ~64 KB). Large XComs hurt DB performance regardless. Practical rule: keep XComs to small scalars/short strings/small dicts (a few KB); for anything bigger, write the payload to S3 and push only the path (a custom XCom backend automates this).

**Q: When would you use `pool_slots=2` on a task?**
A: When one task consumes roughly twice the resources of a normal task (e.g., a heavy Spark submit that saturates DB connections). Setting `pool_slots=2` makes it consume 2 slots in the pool, so the pool's slot count correctly reflects DB load rather than task count.

**Q: What is the Triggerer's `default_capacity`?**
A: `1000` — the max concurrent triggers a single Triggerer process handles. Each trigger is a coroutine in an asyncio event loop. For most use cases, one Triggerer is sufficient.

**Q: What happens if the Triggerer process crashes?**
A: Tasks in `deferred` state will stay `deferred` until the Triggerer restarts. On restart, the Triggerer re-reads all `deferred` task instances from the metadata DB and resumes their triggers. No tasks are lost — the trigger's `serialize()` method ensures it can be reconstructed from the DB.

**Q: In MWAA, where exactly do you set the Secrets Manager backend?**
A: In the MWAA console → Environment → Airflow configuration overrides. Two keys:
- `secrets.backend` = `airflow.providers.amazon.aws.secrets.secrets_manager.SecretsManagerBackend`
- `secrets.backend_kwargs` = `{"connections_prefix":"airflow/connections","variables_prefix":"airflow/variables","profile_name":null}`

**Q: What executor does MWAA use?**
A: CeleryExecutor. The broker is managed by AWS — you don't configure it. You set `min_workers` and `max_workers` in the MWAA console. Workers scale automatically.

**Q: What is the difference between a pool and `max_active_tasks`?**
A: `max_active_tasks` (on the DAG) limits concurrent tasks *across all runs of one DAG*. A pool limits concurrent tasks *across all DAGs* that use that pool. Use `max_active_tasks` for per-DAG rate limits; use pools for shared resource (DB connection, API rate limit) protection across multiple DAGs.

**Q: What is `weight_rule="downstream"` used for?**
A: It sets a task's effective priority to its own weight plus the sum of all downstream tasks' weights. Tasks that unblock the most downstream work get scheduled first. Useful in long-chain DAGs where you want the critical path to execute preferentially.

**Q: Can you clear a single task instance and rerun it without rerunning the whole DAG?**
A: Yes. In the Airflow UI: DAG → Grid view → click the task instance → Clear. This resets its state to `none` and the scheduler will re-schedule it. You can also cascade the clear downstream. Via CLI: `airflow tasks clear -t task_id -s 2026-01-01 -e 2026-01-01 dag_id`.

**Q: What is the difference between an Operator and a Hook?**
A: An operator is a task — it appears in the DAG, has a state in the metadata DB, and gets executed on a worker. A hook is a connection manager — it is a Python object instantiated *inside* an operator's `execute()` method (or a `@task` callable) to talk to an external system. Hooks read credentials from Airflow Connections. Operators define *what* to do; hooks define *how to connect* to do it. You can use the same `PostgresHook` inside a dozen different operators without duplicating connection code.

**Q: What does `template_fields` do on a custom operator?**
A: It tells Airflow which constructor arguments should have Jinja templates rendered before `execute()` is called. If you declare `template_fields = ("table", "partition_date")` and pass `partition_date="{{ ds }}"`, Airflow renders `{{ ds }}` to the actual date string at runtime. Without `template_fields`, `{{ ds }}` is passed as a literal string to `execute()`.

**Q: When would you use TaskFlow `@task` over `PythonOperator`?**
A: Use `@task` when the task is pure Python and data flows naturally as function arguments between tasks — it eliminates explicit XCom push/pull. Use classic `PythonOperator` (or a provider operator) when you need provider-specific operators (they are not exposed as decorators), when you need fine-grained control over `op_args` / `templates_dict`, or when the team is maintaining a large existing codebase in the classic style. The underlying execution mechanism is identical — `@task` is syntactic sugar.

**Q: What is the correct trigger rule to use at a join task after a BranchPythonOperator?**
A: `none_failed_min_one_success`. The default `all_success` fails the join task when a branch is skipped (a skipped task is not a success). `none_failed_min_one_success` requires at least one upstream to have succeeded and none to have outright failed — it treats `skipped` as acceptable.

**Q: What is the difference between TaskGroup and SubDagOperator?**
A: TaskGroup is a pure UI grouping within one DAG — no separate DagRun, no extra scheduler overhead. SubDagOperator created a child DAG with its own DagRun, which added DB overhead and had state-propagation edge cases (a failed child DagRun didn't always propagate retries correctly to the parent). SubDagOperator is deprecated as of Airflow 2.0 and removed in 3.0. Always use TaskGroup.

**Q: What is a provider package and why does it matter for MWAA?**
A: A provider package (`apache-airflow-providers-*`) is a separately versioned PyPI package that ships operators, hooks, sensors, and triggers for a specific system. In MWAA, providers are pre-installed for the selected Airflow version, but you can pin or upgrade them via `requirements.txt` in S3. Do not pin `apache-airflow` itself in MWAA's requirements.txt — MWAA manages the core version. Only pin providers and third-party libraries.

**Q: What is a Dataset in Airflow 2.4+?**
A: A named logical resource (usually an S3 path or table name) that a DAG declares it produces or consumes. When a producer DAG run writes a Dataset, Airflow automatically triggers all DAGs that declare that Dataset as an inlet. Replaces complex sensor-based cross-DAG dependencies with a declarative data-driven trigger model.

```python
from airflow import Dataset

orders_dataset = Dataset("s3://my-bucket/orders/")

# Producer DAG
with DAG(..., schedule="@daily") as producer:
    PythonOperator(..., outlets=[orders_dataset])

# Consumer DAG — triggered automatically when producer writes orders_dataset
with DAG(..., schedule=[orders_dataset]) as consumer:
    ...
```

**Q: What is dynamic task mapping and when would you use it over a for-loop at parse time?**
A: Dynamic task mapping (`.expand()` / `.partial().expand()`) creates task instances at runtime based on a list that may come from an XCom, not from static Python code at parse time. A parse-time `for` loop creates a fixed number of tasks every time the DAG file is parsed — you must redeploy to change the fan-out. With `.expand()`, a `get_partitions` task discovers the list at runtime (e.g. by listing S3 keys), and Airflow fans out `process_partition` to one instance per item. Use dynamic mapping whenever the parallelism count is not known until the DAG Run starts.

**Q: What is the difference between `.expand()` and `.expand_kwargs()`?**
A: `.expand()` maps a single argument across a list — every mapped instance gets a different value for that one argument, while other arguments (if any) are fixed via `.partial()`. `.expand_kwargs()` maps over a list of dicts — each dict is unpacked as keyword arguments for one mapped instance. Use `.expand_kwargs()` when each instance needs a unique combination of multiple arguments that cannot be expressed by fixing some and varying one.

**Q: What happens to the results of a mapped task? How does a downstream task consume them?**
A: The downstream `@task` function receives a list of all mapped results as a single argument — Airflow waits for all instances to complete and collects their return values (XComs) into a list. This is the "reduce" step. For example, if `process_partition.expand(partition=parts)` produces `[100, 200, 300]`, a downstream `summarise(counts)` call receives `counts = [100, 200, 300]` as a Python list.

**Q: What is the difference between a Dataset trigger and an ExternalTaskSensor?**
A: An `ExternalTaskSensor` polls the metadata DB until a specific upstream DAG Run (matched by `dag_id`, `task_id`, and `execution_date`) is in a success state. It holds a worker slot while polling and requires both DAGs to share the same schedule interval for date alignment. A Dataset trigger is event-driven — the producer task marks a Dataset as updated via `outlets`, and Airflow triggers all consumer DAGs when all their listed Datasets have been updated, without any polling or worker slot consumption. Datasets are looser (URI-based, no schedule coupling) but cannot wait for a specific DAG Run version.

**Q: Why is idempotency critical for Airflow tasks? What patterns enforce it?**
A: Airflow tasks are regularly re-run: retries after failure, manual clears, backfills, and disaster recovery scenarios. A non-idempotent task (e.g., one that appends rows without deduplication) creates duplicates on every re-run. The three main patterns: (1) partition overwrite — `INSERT OVERWRITE PARTITION (dt='{{ ds }}')` replaces the partition entirely on each run; (2) DELETE + INSERT — delete the partition rows, then re-insert; (3) MERGE / UPSERT — match on primary key, update or insert. All three use `{{ ds }}` (the `logical_date`) as the partition key, never `NOW()`, which would make the output non-deterministic.

**Q: What is the difference between poke mode and reschedule mode for sensors? When should you use each?**
A: In poke mode (default), the sensor holds a worker slot for its entire lifetime, calling `poke()` in a sleep loop. In reschedule mode, after each failed `poke()` the task releases its slot (state → `up_for_reschedule`), and the scheduler re-queues it after `poke_interval` seconds (state → `running` → calls `poke()` → releases again). Rule of thumb: use poke for short waits (< 5 minutes) where the scheduling overhead of multiple state transitions outweighs the slot cost; use reschedule for long waits (hours) or when many sensors would run concurrently. For the highest efficiency (no slot cost, no per-poll DB writes), use deferrable sensors, but they require the Triggerer process.

**Q: Walk me through debugging a scenario where 30 tasks are stuck in "queued" and nothing is running.**
A: Step-by-step: (1) Check `airflow pools list` — if the pool is full (0 open slots), either slots are genuinely in use, or zombie tasks hold slots. (2) Check `airflow tasks states-for-dag-run` for stuck `running` tasks — if their worker processes are gone, they are zombies. Clear them to free slots. (3) Check `core.parallelism` — if total running tasks already equals this limit, no new tasks will start regardless of pool availability; raise the limit or wait for tasks to complete. (4) Check `max_active_tasks` on the DAG — if this is reached, the scheduler won't queue more from that DAG. (5) Check executor health: for CeleryExecutor, verify the broker is reachable and workers are alive (`airflow celery status`); for KubernetesExecutor, check `kubectl get pods -n airflow` for pods stuck in `Pending`. Usually the answer is zombie slots or a pool misconfiguration.

**Q: What does `airflow db migrate` do, and when must you run it?**
A: `airflow db migrate` (called `airflow db upgrade` in older versions) applies schema migrations to the metadata DB. You must run it after upgrading the Airflow version — each release may add tables, columns, or indexes. Failing to run it after an upgrade causes runtime errors when the code tries to read/write columns that don't exist yet. In MWAA, AWS runs the migration automatically when you upgrade the environment. In self-managed deployments, run `airflow db migrate` as part of your deployment process, before starting the scheduler and webserver.
