# Airflow Local Dev — Startup Guide

Minimal Airflow 2.8 stack: Postgres metadata DB + LocalExecutor + Triggerer.
No Celery, no Redis, no extra broker — just what you need to run and observe
DAGs locally while studying for interviews.

## Prerequisites

- Docker Desktop running (4 GB RAM minimum allocated)
- `docker compose` v2 (`docker compose version`)

## Directory layout

```
hands_on/airflow/
├── docker-compose.yml          Airflow 2.8 + Postgres + Triggerer
├── dags/
│   ├── dag_01_orders_pipeline.py        XCom push/pull, retries, pool, SLA
│   ├── dag_02_sensor_and_deferrable.py  FileSensor + custom deferrable operator
│   ├── dag_03_hooks_and_operators.py    custom hook/operator, TaskFlow vs classic, branching, TaskGroups
│   ├── dag_04_dynamic_and_datasets.py   dynamic task mapping + Dataset-aware scheduling (two DAGs)
│   └── dag_05_retries_and_backoff.py    retries, exponential backoff, failure propagation
├── logs/                       auto-created on first run
├── plugins/                    custom hooks/operators (see plugins/ layout below)
│   ├── hooks/postgres_query_hook.py
│   └── operators/audit_count_operator.py
└── README.md                   this file
```

> **Plugin imports:** Airflow adds `/opt/airflow/plugins` to `sys.path`, so import
> plugin modules as top-level packages — `from operators.audit_count_operator import ...`
> and `from hooks.postgres_query_hook import ...`. Do **not** prefix with `plugins.`
> (`/opt/airflow` is not on the path, so `import plugins` raises `ModuleNotFoundError`).

## Start the stack

```bash
cd /Users/bharaththati/ws/claude_projects/interview_checklist/hands_on/airflow

# Create log and plugin dirs (first time only)
mkdir -p logs plugins

# Pull images and initialise the metadata DB
docker compose up airflow-init

# Start all services (scheduler, webserver, triggerer, postgres)
docker compose up -d

# Watch logs
docker compose logs -f scheduler
```

Wait ~30 seconds after `up -d`. The webserver health check confirms readiness:

```bash
docker compose ps
# webserver should show (healthy)
```

## Login

Open http://localhost:8080

```
Username: admin
Password: admin
```

## Create the pool used by dag_01

In the Airflow UI: Admin → Pools → + (plus button)

| Pool name | Slots | Description |
|---|---|---|
| `redshift_pool` | 5 | Max concurrent Redshift load tasks |

Or via CLI:

```bash
docker compose exec scheduler airflow pools set redshift_pool 5 "Redshift connection pool"
```

## Create the Variables used by dag_01 (optional)

`dag_01` reads runtime config from **Airflow Variables** (Admin → Variables) instead of
hard-coding it. Both reads pass a `default_var`, so the DAG runs fine without these —
setting them just overrides the defaults and shows the mechanism.

In the UI: Admin → Variables → + , add:

| Key | Value | Notes |
|---|---|---|
| `orders_data_lake_bucket` | `my-data-lake` | scalar string |
| `orders_pipeline_config` | `{"min_valid_rows": 1000, "source_db": "orders_rds_prod"}` | JSON — read with `deserialize_json=True` |

Or via CLI:

```bash
docker compose exec scheduler airflow variables set orders_data_lake_bucket my-data-lake
docker compose exec scheduler airflow variables set orders_pipeline_config \
  '{"min_valid_rows": 1000, "source_db": "orders_rds_prod"}'
```

After a run, the `extract_orders` log prints the resolved config, e.g.
`[config] bucket=my-data-lake pipeline_cfg={'min_valid_rows': 1000, ...}`.

> **Masking:** Airflow auto-hides a Variable's value in the UI and logs if its key
> contains `password`, `secret`, `api_key`, `token`, etc. (`secret` by default, via
> `hide_sensitive_var_conn_fields`). Name a secret Variable `slack_token`, not
> `slack_tokken`, and it's masked automatically. For real secrets prefer a **secrets
> backend** (AWS Secrets Manager) over the Variables table — see §9/§10 of the internals doc.

## Trigger dag_01 manually

```bash
# Trigger for a specific logical_date
docker compose exec scheduler airflow dags trigger -e 2026-01-15 01_orders_pipeline

# Or unpause and let the scheduler pick it up
docker compose exec scheduler airflow dags unpause 01_orders_pipeline
```

Watch the task states in the UI: Grid view → click a task instance → Logs.

## Trigger dag_02 (deferrable demo)

**One-time setup — add the `fs_default` connection** (the FileSensor needs it; without it the sensor path fails with ``The conn_id `fs_default` isn't defined``):

```bash
docker compose exec scheduler airflow connections add fs_default \
  --conn-type fs --conn-extra '{"path": "/"}'
```

`dag_02` also declares a `target_date` **param**, so its ▶ button opens a trigger
form with a date picker (even day → deferrable path, odd day → sensor path). The
param default can be overridden per run via `--conf`, which `choose_path` reads
alongside `dag_run.conf` to show params-vs-conf side by side in the task log.

```bash
# Deferrable path (even day) — pass the date via conf, not -e
docker compose exec scheduler airflow dags trigger 02_sensor_and_deferrable_demo \
  --conf '{"target_date": "2026-01-14"}'
```

Watch the task go `running` → `deferred` → `scheduled` → `running` → `success` in the Grid view. The Triggerer handles the async wait.

```bash
# Sensor path (odd day)
docker compose exec scheduler airflow dags trigger 02_sensor_and_deferrable_demo \
  --conf '{"target_date": "2026-01-15"}'
```

> Note: the branch now keys off the `target_date` **param**, not the run's logical
> date — so `--conf` (or the UI date picker) controls it. That's deliberate: the
> Airflow UI can't set logical_date, but it *can* set params, so this is the path
> that works from the UI.

## Inspect XComs

After dag_01 completes:
- UI: Admin → XComs — filter by `dag_id = 01_orders_pipeline`
- You will see keys: `return_value`, `s3_path`, `source_db`, `output_path`, `branch_result`

Via CLI:

```bash
docker compose exec scheduler airflow tasks states-for-dag-run 01_orders_pipeline <run_id>
```

## Inspect task states

```bash
# List recent runs
docker compose exec scheduler airflow dags list-runs -d 01_orders_pipeline

# Check task instance state
docker compose exec scheduler airflow tasks state 01_orders_pipeline extract_orders 2026-01-15
```

## Clear and rerun a single task

```bash
# Clear extract_orders for 2026-01-15 (resets it to 'none' so scheduler reruns it)
docker compose exec scheduler airflow tasks clear -t extract_orders \
  -s 2026-01-15 -e 2026-01-15 01_orders_pipeline
```

## Verify Triggerer is running

```bash
docker compose ps triggerer
# Should show (healthy)

# Check it has registered the trigger when dag_02 deferrable path runs
docker compose logs triggerer | grep "WaitSecondsAsyncTrigger"
```

## Stop and clean up

```bash
# Stop containers (keep volumes — DB data preserved)
docker compose down

# Full teardown including Postgres data
docker compose down -v
```

## What to observe in interviews (hands-on signals)

- Show the task state transition in the Grid view for a deferrable task: `running` → `deferred` → `running`.
- Show XCom values in Admin → XComs and explain why you would NOT push a DataFrame there.
- Explain the Pool: show `redshift_pool` in Admin → Pools, explain how slots cap concurrency.
- Show `catchup=False` in the DAG source and explain what happens without it.
- Show the Triggerer service in `docker compose ps` and explain its async event loop model.

---

## dag_03: Hooks, Operators, TaskFlow, Branching, TaskGroups

`dags/dag_03_hooks_and_operators.py` demonstrates the building blocks covered in sections 11–18 of `docs/09_airflow_internals.md`.

### What this DAG does

```
start
  └─► setup_demo_table          PythonOperator — creates 'orders' table + inserts rows via PostgresHook
        ├─► classic_group        TaskGroup: extract + summarise in PythonOperator (classic XCom push/pull)
        ├─► taskflow_group       TaskGroup: same logic in @task decorators (implicit XCom)
        └─► audit_orders         AuditCountOperator (custom BaseOperator subclass, template_fields)
              └─► decide_load_path  BranchPythonOperator — picks bulk vs upsert based on row count XCom
                    ├─► load_group.bulk_load    (TaskGroup, runs if rows ≥ 3000)
                    └─► load_group.upsert_load  (TaskGroup, runs if rows < 3000)
                          └─► post_load_notify  trigger_rule='none_failed_min_one_success'
                                └─► end
```

### Setup: add the Postgres connection

The DAG reads from the local docker-compose Postgres. Add the connection once:

```bash
docker compose exec scheduler airflow connections add postgres_default \
  --conn-type postgres \
  --conn-host postgres \
  --conn-port 5432 \
  --conn-login airflow \
  --conn-password airflow \
  --conn-schema airflow
```

Verify:

```bash
docker compose exec scheduler airflow connections get postgres_default
```

### Trigger dag_03

```bash
# Trigger for a specific date
docker compose exec scheduler airflow dags trigger -e 2026-01-15 03_hooks_and_operators_demo

# Or unpause and let the scheduler run it
docker compose exec scheduler airflow dags unpause 03_hooks_and_operators_demo
```

### What to observe

**TaskGroup grouping in the UI:**
In the Graph view, `classic_group`, `taskflow_group`, and `load_group` appear as collapsible boxes. Click to expand and see individual tasks. Compare this to having 8 tasks flat in the graph.

**TaskFlow vs classic XCom:**
After a run, go to Admin → XComs:
- `classic_group.classic_extract` → key `return_value` → shows the dict `{"row_count": ..., "s3_path": ...}`
- `taskflow_group.taskflow_extract` → key `return_value` → same shape; wired automatically
Both are identical in the XCom table — TaskFlow just hides the push/pull code.

**BranchPythonOperator:**
In the Grid view, one of `load_group.bulk_load` or `load_group.upsert_load` will be green (success), the other pink (skipped). The `post_load_notify` task runs because of `trigger_rule='none_failed_min_one_success'`.

Change the trigger_rule on `post_load_notify` to `all_success`, re-run, and watch `post_load_notify` become `upstream_failed` — that's the bug `none_failed_min_one_success` prevents.

**Custom AuditCountOperator:**
Click `audit_orders` in the Graph → Task Instance Details. You will see the operator class is `AuditCountOperator` (not PythonOperator). The row count is pushed to XCom and then read by `decide_load_path`. The `pipeline_audit` table is written — check it:

```bash
docker compose exec postgres psql -U airflow -c "SELECT * FROM pipeline_audit ORDER BY checked_at DESC LIMIT 5;"
```

**Custom PostgresQueryHook inside the operator:**
The hook is instantiated inside `AuditCountOperator.execute()`. It reads the `postgres_default` connection — swap the connection ID to point at any Postgres without touching the operator code.

---

---

## dag_04: Dynamic Task Mapping and Dataset-Aware Scheduling

`dags/dag_04_dynamic_and_datasets.py` contains **two DAGs in one file** that demonstrate the Airflow 2.3+ / 2.4+ features covered in sections 19–20 of `docs/09_airflow_internals.md`.

### Two DAGs at a glance

```
04a_orders_producer        (daily cron schedule)
  └─► create_summary_table   PythonOperator — CREATE TABLE IF NOT EXISTS
        └─► write_orders_summary
              outlets=[Dataset("postgres://orders_summary")]
                    ← marks the Dataset as updated on success

04b_dynamic_consumer     (schedule=[Dataset("postgres://orders_summary")])
  └─► start
        └─► get_regions      @task — queries DB at runtime, returns list of regions
              └─► process_region   ← DYNAMICALLY MAPPED (.partial().expand(region=))
                    └─► summarise_results   ← reduce step, receives full list
                          └─► end
```

### Setup (same postgres_default connection as dag_03)

If not already added:

```bash
docker compose exec scheduler airflow connections add postgres_default \
  --conn-type postgres \
  --conn-host postgres \
  --conn-port 5432 \
  --conn-login airflow \
  --conn-password airflow \
  --conn-schema airflow
```

### Trigger the producer

```bash
# Trigger the producer for a specific date
docker compose exec scheduler airflow dags trigger -e 2026-06-01 04a_orders_producer
```

After `write_orders_summary` succeeds, Airflow marks the Dataset `postgres://orders_summary` as updated. The consumer DAG `04b_dynamic_consumer` is triggered automatically — no cron needed.

### Observe dynamic mapping in the UI

1. Open http://localhost:8080 and navigate to `04b_dynamic_consumer`.
2. Click **Grid** view and find the `process_region` task row.
3. Expand it — you will see **three sub-rows** (map_index 0, 1, 2), one per region (`ap-south-1`, `eu-west-1`, `us-east-1`).
4. Click an individual map instance to view its logs and XCom. Each log shows the region, order count, and its map_index.

### Observe the Dataset trigger

1. Open the **Datasets** tab in the top nav (Airflow 2.4+).
2. You will see `postgres://orders_summary` listed with:
   - Producer: `04a_orders_producer / write_orders_summary`
   - Consumer: `04b_dynamic_consumer`
3. The event history shows when the Dataset was last updated and which DAG Run produced it.

### Observe the reduce step

After all three mapped `process_region` instances succeed:
- `summarise_results` runs once, receiving a Python list of all three result dicts.
- In Admin → XComs, look for `04b_dynamic_consumer | summarise_results` — its `return_value` shows the aggregated dict.
- The individual `process_region` XComs each have a `map_index` column value (0, 1, or 2).

### Backfill the producer (idempotency demo)

The producer uses DELETE + INSERT — it is safe to re-run for the same date:

```bash
# Run the producer for three dates
docker compose exec scheduler airflow dags backfill \
  --start-date 2026-06-01 --end-date 2026-06-03 04a_orders_producer
```

Each run triggers one consumer run. The consumer fans out over the same three regions each time. Re-running for the same date is safe — the DELETE + INSERT pattern prevents duplicates.

### Key concepts demonstrated

| Concept | Where in the DAG |
|---|---|
| `outlets=[Dataset(...)]` | `write_orders_summary` in the producer |
| `schedule=[Dataset(...)]` | Consumer DAG definition |
| `@task` returning a list for mapping | `get_regions()` |
| `.partial().expand(region=...)` | `process_region` call site |
| `map_index` from context | Inside `process_region` body |
| Reduce step (list of mapped results) | `summarise_results(processed)` |
| Idempotent DELETE + INSERT | `_write_orders_summary` in producer |

---

## plugins/ layout

```
plugins/
├── __init__.py
├── demo_plugin.py                   AirflowPlugin registration (optional — for UI discovery)
├── hooks/
│   ├── __init__.py
│   └── postgres_query_hook.py       Custom hook: wraps PostgresHook with domain helpers
└── operators/
    ├── __init__.py
    └── audit_count_operator.py      Custom operator: AuditCountOperator (BaseOperator subclass)
```

The `docker-compose.yml` already mounts `./plugins:/opt/airflow/plugins`, so these files are available to the scheduler and workers immediately without any image rebuild.

To use the custom operator in a DAG (import as a top-level package — see the plugin-imports note above):

```python
from operators.audit_count_operator import AuditCountOperator
```

To use the custom hook directly in a `@task`:

```python
from hooks.postgres_query_hook import PostgresQueryHook

@task
def my_task(**context):
    hook = PostgresQueryHook(postgres_conn_id="postgres_default")
    count = hook.get_partition_count("orders", context["ds"])
    return count
```

---

## dag_05: Retries, Backoff, and Failure Propagation

`dag_01` *configures* retries but its failing branch never actually fires, so
you never see a retry happen. `dag_05_retries_and_backoff.py` deliberately fails
so you can watch the whole retry lifecycle live in the Grid view.

```
start
  ├─► flaky_then_succeeds   fails tries 1-2, succeeds on try 3  → recovers
  │        └─► after_recovery            (runs: upstream succeeded)
  │
  └─► always_fails          fails every try, exhausts retries   → failed
           ├─► after_failure            (upstream_failed — never runs)
           └─► cleanup   trigger_rule="all_done"  (runs anyway)
end
```

### Trigger it

```bash
docker compose exec scheduler airflow dags trigger 05_retries_and_backoff_demo
```

It's `schedule=None` (manual only). Delays are short (30s base, exponential) so
the whole thing plays out in ~2-3 minutes instead of production-scale minutes/hours.

### What to observe

- **`up_for_retry` cycle:** `flaky_then_succeeds` goes `running` → `up_for_retry`
  → `running` → `up_for_retry` → `running` (success). Two pink retry markers,
  then green. Hover the task in the Grid to see the try count.
- **Exponential backoff timing:** watch the *gap* between attempts on
  `always_fails` grow — ~30s then ~60s (`retry_exponential_backoff=True`).
  Confirm in the task instance details timestamps.
- **Terminal `failed`:** `always_fails` exhausts `retries=2` (attempts 1,2,3) and
  ends red/`failed` — retries don't help a permanent error.
- **`upstream_failed` propagation:** `after_failure` never runs; it's marked
  `upstream_failed`, not `failed`. Different state — important distinction in interviews.
- **`trigger_rule="all_done"`:** `cleanup` runs anyway despite `always_fails`
  failing — the idiomatic pattern for teardown/alerting that must always fire.

### Interview tie-ins (doc §7 Retries + §4 Task States)

- `retry_delay` vs `retry_exponential_backoff` vs `max_retry_delay` (the cap).
- Difference between `failed` (this task blew up) and `upstream_failed`
  (a parent blew up) — and why `all_done` / `none_failed_min_one_success` exist.
- `ti.try_number` (1-based current attempt) vs `ti.max_tries`.

### Tweak and re-run

- Change `flaky_then_succeeds`'s threshold (`attempt <= 2`) to `<= 5` with
  `retries=3` and watch it exhaust retries and fail instead of recovering.
- Set `retry_exponential_backoff=False` and watch the gaps become constant 30s.
```
