# 10 — dbt Deep Dive: Senior/Lead Data Engineer Interview Reference

**How to use this doc:** Read the keyword table first for a quick mental map. Then work through each section in order — definitions, then apollo-specific context, then Q&A. The apollo section is the most important one for your interviews.

---

## Table of Contents

1. [Keywords — Quick Reference](#keywords--quick-reference)
2. [Project Structure](#1-project-structure)
3. [Models, ref(), and source()](#2-models-ref-and-source)
4. [Materializations](#3-materializations)
5. [Incremental Strategies and is_incremental()](#4-incremental-strategies-and-is_incremental)
6. [Snapshots — SCD Type 2](#5-snapshots--scd-type-2)
7. [Tests — Generic and Singular](#6-tests--generic-and-singular)
8. [Macros and Jinja](#7-macros-and-jinja)
9. [Seeds](#8-seeds)
10. [Sources and Freshness](#9-sources-and-freshness)
11. [Exposures](#10-exposures)
12. [Compiled DAG and Lineage](#11-compiled-dag-and-lineage)
13. [dbt Commands — build vs run vs test vs snapshot](#12-dbt-commands--build-vs-run-vs-test-vs-snapshot)
14. [Packages — dbt_utils](#13-packages--dbt_utils)
15. [apollo: 200+ Models on Aurora Postgres via Step Functions](#14-apollo-200-models-on-aurora-postgres-via-step-functions)
16. [Hands-on: Run dbt Against Local Postgres](#15-hands-on-run-dbt-against-local-postgres)
17. [Q&A — Common Interview Questions](#16-qa--common-interview-questions)

---

## Keywords — Quick Reference

| Term | One-line definition |
|---|---|
| **model** | A `.sql` file that defines one transformation; dbt compiles and executes it against your warehouse |
| **ref()** | `{{ ref('model_name') }}` — dbt's way to reference another model; builds the DAG automatically |
| **source()** | `{{ source('schema', 'table') }}` — references a raw table you don't own; enables freshness checks |
| **materialization** | How dbt persists a model: `view`, `table`, `incremental`, or `ephemeral` |
| **incremental** | Only processes new/changed rows; uses a filter controlled by `is_incremental()` |
| **is_incremental()** | Jinja macro that returns `true` when the model already exists in the warehouse (not a full-refresh run) |
| **unique_key** | Config param on incremental models; tells dbt which column(s) to use for merge/upsert |
| **snapshot** | dbt's SCD Type 2 mechanism; adds `dbt_scd_id`, `dbt_updated_at`, `dbt_valid_from`, `dbt_valid_to` columns |
| **strategy (snapshot)** | `timestamp` (uses an `updated_at` column) or `check` (compares listed column values) |
| **generic test** | Built-in test: `unique`, `not_null`, `relationships`, `accepted_values` — declared in YAML |
| **singular test** | A plain `.sql` file in `tests/`; returns rows = failure |
| **macro** | A reusable Jinja function defined in `macros/`; can be called from models, tests, or other macros |
| **seed** | A CSV in `seeds/` that dbt loads into a table; good for static lookup data (country codes, etc.) |
| **freshness** | `source freshness` check: fails if a source table's max timestamp is older than `warn_after`/`error_after` |
| **exposure** | Declares downstream consumers (dashboards, ML models) of your dbt models in YAML |
| **DAG** | Directed Acyclic Graph — the dependency graph dbt builds from `ref()` and `source()` calls |
| **manifest.json** | Artifact produced by dbt compile/run; describes every node in the project; used for slim CI |
| **state:modified** | dbt selector that compares current project to a previous `manifest.json` to find changed models |
| **dbt build** | Runs models + tests + snapshots + seeds in DAG order in one command |
| **dbt_utils** | Community package with helper macros: `surrogate_key`, `date_spine`, `pivot`, `get_column_values`, etc. |
| **profiles.yml** | Local file (never commit it) that holds DB credentials; lives at `~/.dbt/profiles.yml` |
| **dbt_project.yml** | Root config file: project name, model paths, default materializations, variable definitions |
| **slim CI** | Run only models that changed (using `--select state:modified+`) by diffing manifests |
| **ephemeral** | Model materialized as a CTE injected inline — no object created in the warehouse |

---

## 1. Project Structure

A standard dbt project looks like this:

```
my_project/
├── dbt_project.yml          # project config — name, paths, materializations
├── packages.yml             # external package dependencies
├── profiles.yml             # NOT here — lives at ~/.dbt/profiles.yml
├── models/
│   ├── staging/             # 1:1 with source tables, light renaming/casting
│   │   ├── stg_orders.sql
│   │   └── schema.yml       # source declarations + model docs + tests
│   ├── intermediate/        # joins, business logic, not exposed to BI
│   │   └── int_order_items_enriched.sql
│   └── marts/               # final consumer-facing models
│       ├── finance/
│       │   └── fct_revenue.sql
│       └── schema.yml
├── snapshots/
│   └── snap_customers.sql
├── seeds/
│   └── country_codes.csv
├── macros/
│   └── generate_surrogate_key.sql
├── tests/
│   └── assert_revenue_positive.sql   # singular tests
├── analyses/                # ad-hoc queries, not run by default
└── target/                  # compiled SQL, artifacts — .gitignore this
    ├── manifest.json
    └── compiled/
```

**Layer convention:** staging → intermediate → marts. Staging models are named `stg_<source>_<entity>`. Marts are named `fct_<entity>` (facts) or `dim_<entity>` (dimensions). Intermediate is `int_<description>`.

**In interviews:** If asked "how do you organise 200 models?", the answer is this layered structure. Each layer has a clear purpose. BI tools only reference `marts/`.

---

## 2. Models, ref(), and source()

A model is just a `.sql` file with a `SELECT` statement. dbt wraps it in `CREATE TABLE AS` or `CREATE VIEW AS` depending on the materialization.

```sql
-- models/staging/stg_orders.sql
select
    order_id,
    customer_id,
    cast(order_date as date)  as order_date,
    amount_inr
from {{ source('raw', 'orders') }}
```

```sql
-- models/marts/fct_revenue.sql
select
    o.order_date,
    c.customer_segment,
    sum(o.amount_inr) as total_revenue_inr
from {{ ref('stg_orders') }}        as o
left join {{ ref('dim_customers') }} as c using (customer_id)
group by 1, 2
```

**ref()** does three things:
1. Tells dbt "this model depends on that model" — builds the DAG.
2. Resolves to the correct schema/database for the environment (`dev` vs `prod`).
3. Makes the dependency explicit so `dbt run --select fct_revenue+` runs all upstream models too.

**source()** is for tables you don't own (raw ingestion layer). It enables freshness checks and clearly separates "what we control" from "what lands from upstream".

```yaml
# models/staging/schema.yml
sources:
  - name: raw
    database: analytics
    schema: raw_ingestion
    tables:
      - name: orders
        loaded_at_field: _ingested_at    # used for freshness
        freshness:
          warn_after: {count: 6, period: hour}
          error_after: {count: 24, period: hour}
```

**In interviews:** "ref() is how dbt builds the DAG. Without it you'd have to manually specify dependencies. source() is the boundary between what you own and what you ingest."

---

## 3. Materializations

| Materialization | What dbt creates | When to use |
|---|---|---|
| `view` | A DB view, re-executed every query | Staging models, lightweight transforms |
| `table` | A full table, rebuilt every run | Downstream marts, anything queried heavily |
| `incremental` | A table that only processes new rows | Large fact tables, event logs |
| `ephemeral` | A CTE injected inline, no DB object | Intermediate transforms called once, not queried directly |

Set in `dbt_project.yml` as a default, or override per model:

```yaml
# dbt_project.yml
models:
  my_project:
    staging:
      +materialized: view
    marts:
      +materialized: table
      finance:
        +materialized: incremental
```

Or at the top of a model file:

```sql
{{ config(materialized='incremental', unique_key='order_id') }}

select ...
```

**Ephemeral gotcha:** ephemeral models can't be tested directly and don't appear in the warehouse. If another model references an ephemeral model, dbt inlines it as a CTE at compile time. Avoid chains of ephemeral models — the compiled SQL becomes enormous.

**In interviews:** "I use views for staging so there's no storage cost and I'm always querying fresh source data. Marts are tables because BI tools need fast query times. Large event tables are incremental to avoid reprocessing billions of rows every run."

---

## 4. Incremental Strategies and is_incremental()

### The core idea

On the first run (or `--full-refresh`), dbt builds the full table. On subsequent runs, dbt filters the source query to only new/changed rows and merges or appends them.

The filter is controlled by `is_incremental()`:

```sql
{{ config(
    materialized='incremental',
    unique_key='order_id',
    incremental_strategy='merge'
) }}

select
    order_id,
    customer_id,
    order_date,
    status,
    amount_inr,
    updated_at
from {{ source('raw', 'orders') }}

{% if is_incremental() %}
    where updated_at > (select max(updated_at) from {{ this }})
{% endif %}
```

`{{ this }}` refers to the model's own table in the warehouse.

`is_incremental()` returns `true` when:
- The table already exists in the warehouse, AND
- The run is not a `--full-refresh` run.

### The three strategies

| Strategy | What dbt does | When to use |
|---|---|---|
| `append` | `INSERT` new rows, no dedup | Immutable event logs where duplicates can't happen |
| `merge` | `MERGE` / upsert on `unique_key` | Most fact tables — handles late updates to existing rows |
| `delete+insert` | Delete matching rows, then insert | Warehouses that don't support `MERGE` natively; bulk replace of changed partitions |

```sql
-- append: no unique_key needed
{{ config(materialized='incremental', incremental_strategy='append') }}

-- merge: requires unique_key
{{ config(materialized='incremental', unique_key='order_id', incremental_strategy='merge') }}

-- delete+insert: requires unique_key (acts as partition key)
{{ config(
    materialized='incremental',
    unique_key='order_date',
    incremental_strategy='delete+insert'
) }}
```

**Lookback window pattern** (protects against late-arriving data):

```sql
{% if is_incremental() %}
    where updated_at > (
        select dateadd(hour, -3, max(updated_at)) from {{ this }}
    )
{% endif %}
```

Subtract 3 hours from the max timestamp to reprocess the last 3 hours. Catches late updates without a full rebuild.

**Full refresh:** `dbt run --full-refresh --select fct_orders` — drops and rebuilds the table from scratch. Use during schema changes or after data quality issues.

**In interviews:** "On incremental models I always ask: can rows update after insertion? If yes, I need merge with a unique_key, not append. And I add a lookback window because late data is real."

---

## 5. Snapshots — SCD Type 2

Snapshots capture the state of a table over time. dbt adds four columns:

| Column | Meaning |
|---|---|
| `dbt_scd_id` | Surrogate key for the snapshot row |
| `dbt_updated_at` | When this snapshot row was last updated |
| `dbt_valid_from` | When this version of the row became active |
| `dbt_valid_to` | When this version was superseded (`null` = current) |

```sql
-- snapshots/snap_customers.sql
{% snapshot snap_customers %}

{{
    config(
        target_schema='snapshots',
        unique_key='customer_id',
        strategy='timestamp',
        updated_at='updated_at'
    )
}}

select
    customer_id,
    customer_name,
    customer_tier,
    city
from {{ source('raw', 'customers') }}

{% endsnapshot %}
```

### timestamp vs check strategy

**`timestamp`** — uses a column like `updated_at` to detect changes. If the source row's `updated_at` is newer than the snapshot, dbt closes the old record and inserts a new one. Requires a reliable `updated_at` column on the source.

**`check`** — dbt compares the values of named columns between runs. If any listed column changed, it creates a new snapshot record. Use when the source has no `updated_at`.

```sql
{{
    config(
        strategy='check',
        check_cols=['customer_tier', 'city']   -- only track changes to these
    )
}}
```

**`check_cols='all'`** checks every column — expensive on wide tables. Be specific.

**What the SCD Type 2 table looks like:**

| customer_id | customer_tier | city | dbt_valid_from | dbt_valid_to |
|---|---|---|---|---|
| 101 | Silver | Hyderabad | 2025-01-01 | 2025-06-01 |
| 101 | Gold | Hyderabad | 2025-06-01 | null |

**Run snapshots with:** `dbt snapshot` (separate command from `dbt run`).

**In interviews:** "I use snapshots for slowly changing dimensions — customer tier, account status, product category. The timestamp strategy is preferred when the source has a reliable updated_at. Check strategy is the fallback when it doesn't."

---

## 6. Tests — Generic and Singular

### Generic tests (declared in YAML)

```yaml
# models/marts/schema.yml
models:
  - name: fct_revenue
    columns:
      - name: order_id
        tests:
          - unique
          - not_null
      - name: customer_id
        tests:
          - not_null
          - relationships:
              to: ref('dim_customers')
              field: customer_id
      - name: status
        tests:
          - accepted_values:
              values: ['placed', 'shipped', 'delivered', 'cancelled']
```

The four built-in generic tests:
- **`unique`** — no duplicate values in the column.
- **`not_null`** — no `NULL` values.
- **`relationships`** — referential integrity: every value in this column exists in the referenced model.
- **`accepted_values`** — column only contains values from the provided list.

dbt compiles each generic test into a SQL query that returns failing rows. Zero rows = pass. Any rows = fail.

### Singular tests (`.sql` files in `tests/`)

A singular test is a plain SQL query that returns the rows that fail the condition.

```sql
-- tests/assert_revenue_non_negative.sql
select
    order_id,
    amount_inr
from {{ ref('fct_revenue') }}
where amount_inr < 0
```

If this query returns any rows, the test fails. Zero rows = pass.

Use singular tests for business logic that can't be expressed as generic tests: "daily revenue should never drop more than 50% from the previous day", "every Gold-tier customer must have at least one purchase in the last 90 days".

### Severity

```yaml
- name: order_id
  tests:
    - unique:
        severity: warn    # don't fail the pipeline, just log
    - not_null:
        severity: error   # fail the pipeline
```

**Run tests with:** `dbt test` or include them in `dbt build`.

**In interviews:** "Generic tests cover the basics — uniqueness, nulls, referential integrity. For business-rule validation I write singular tests. In apollo, every mart model has at minimum a unique + not_null test on the primary key."

---

## 7. Macros and Jinja

Macros are reusable Jinja functions. They live in `macros/` and can be called from models, other macros, or tests.

```sql
-- macros/cents_to_rupees.sql
{% macro cents_to_rupees(column_name) %}
    round({{ column_name }} / 100.0, 2)
{% endmacro %}
```

```sql
-- models/marts/fct_payments.sql
select
    payment_id,
    {{ cents_to_rupees('amount_cents') }} as amount_inr
from {{ ref('stg_payments') }}
```

### Common Jinja patterns in models

```sql
-- if/else
{% if target.name == 'prod' %}
    where event_date >= '2020-01-01'
{% else %}
    where event_date >= dateadd(day, -7, current_date)  -- dev: last 7 days only
{% endif %}

-- set variables
{% set payment_methods = ['card', 'upi', 'netbanking'] %}

-- for loop (generate columns dynamically)
select
    order_date,
    {% for method in payment_methods %}
    sum(case when payment_method = '{{ method }}' then amount_inr end) as {{ method }}_revenue
    {% if not loop.last %},{% endif %}
    {% endfor %}
from {{ ref('stg_payments') }}
group by 1
```

### run_query macro (execute SQL inside a macro)

```sql
{% macro get_active_segments() %}
    {% set results = run_query("select distinct segment from " ~ ref('dim_segments')) %}
    {% if execute %}
        {{ return(results.columns[0].values()) }}
    {% endif %}
{% endmacro %}
```

`execute` is a dbt-provided flag that is `true` during actual execution, `false` during parsing. Always guard `run_query` with `{% if execute %}`.

**In interviews:** "Macros are how we avoid copy-pasting SQL logic. In apollo, we have macros for common window functions, for generating fiscal period labels, and for the standard audit columns we add to every mart."

---

## 8. Seeds

Seeds are CSV files in `seeds/` that dbt loads as tables. Use them for small, static reference data that belongs in version control.

```
seeds/
├── country_codes.csv
└── tax_rates.csv
```

```csv
# seeds/country_codes.csv
country_code,country_name,region
IN,India,APAC
US,United States,AMER
SG,Singapore,APAC
```

```bash
dbt seed                        # load all seeds
dbt seed --select country_codes # load one seed
```

Seeds support column type overrides in `dbt_project.yml`:

```yaml
seeds:
  my_project:
    country_codes:
      +column_types:
        country_code: varchar(2)
```

**When not to use seeds:** anything larger than a few thousand rows, anything that changes frequently, anything that should be loaded from a real pipeline. Seeds are for static lookup tables only.

---

## 9. Sources and Freshness

Sources declare the raw tables your project reads from but doesn't own.

```yaml
sources:
  - name: raw_finance
    database: analytics_db
    schema: raw
    loader: fivetran
    tables:
      - name: gl_transactions
        loaded_at_field: _fivetran_synced
        freshness:
          warn_after:  {count: 6,  period: hour}
          error_after: {count: 24, period: hour}
        columns:
          - name: transaction_id
            tests:
              - unique
              - not_null
```

Run freshness check: `dbt source freshness`

dbt runs `select max(_fivetran_synced) from raw.gl_transactions` and compares to the current time. If the gap exceeds `warn_after` or `error_after`, it flags it.

**In interviews:** "source freshness is a lightweight SLA check on your raw tables. In apollo, we run it before the dbt pipeline starts — if the source data is stale, we fail fast before wasting compute on transforms built on bad data."

---

## 10. Exposures

Exposures document downstream consumers of your dbt models — dashboards, ML models, other systems.

```yaml
exposures:
  - name: executive_revenue_dashboard
    type: dashboard
    maturity: high
    url: https://metabase.company.com/dashboard/42
    description: "CFO-facing daily revenue dashboard"
    depends_on:
      - ref('fct_revenue')
      - ref('dim_customers')
    owner:
      name: Bharath
      email: bharath@company.com
```

Types: `dashboard`, `notebook`, `analysis`, `ml`, `application`.

Exposures show up in `dbt docs` lineage as terminal nodes. They answer "what breaks if I change this model?" — you can see which dashboards depend on `fct_revenue` without asking around.

**In interviews:** "Exposures are how we communicate downstream impact. Before changing a mart model in apollo, I check exposures to know which Step Function workflows and dashboards will be affected."

---

## 11. Compiled DAG and Lineage

Every `ref()` and `source()` call is an edge in the DAG. dbt builds this graph at parse time (no DB connection needed) and uses it to:
- Determine execution order.
- Support partial runs with selectors.
- Generate lineage in `dbt docs`.

### Selectors

```bash
# run one model
dbt run --select fct_revenue

# run fct_revenue and all its upstream dependencies
dbt run --select +fct_revenue

# run fct_revenue and all its downstream dependents
dbt run --select fct_revenue+

# run everything in the marts/finance directory
dbt run --select marts/finance

# run only models that changed vs the previous manifest
dbt run --select state:modified+

# exclude a model
dbt run --select +fct_revenue --exclude stg_payments
```

### manifest.json

Every `dbt compile`, `dbt run`, or `dbt build` writes `target/manifest.json`. It is a full JSON snapshot of the project's graph: every node, its SQL, its dependencies, its config, its tests.

This file is the key to **slim CI** (see the apollo section).

```bash
# generate docs and serve locally
dbt docs generate
dbt docs serve   # opens on http://localhost:8080
```

**In interviews:** "The DAG is automatic — as long as you use ref() everywhere, dbt tracks all dependencies. dbt docs gives you a visual lineage graph that non-engineers can also read."

---

## 12. dbt Commands — build vs run vs test vs snapshot

| Command | What it does |
|---|---|
| `dbt run` | Executes models (creates views/tables). Does not run tests or snapshots. |
| `dbt test` | Runs all tests (generic + singular). Does not run models. |
| `dbt snapshot` | Runs snapshot blocks only. |
| `dbt seed` | Loads CSV seeds. |
| `dbt build` | Runs seeds → models → tests → snapshots in DAG order. One command for everything. |
| `dbt compile` | Generates compiled SQL in `target/compiled/` without executing it. |
| `dbt source freshness` | Checks source table freshness. |
| `dbt docs generate` | Generates `catalog.json` + `manifest.json` for the docs site. |
| `dbt run --full-refresh` | Rebuilds incremental models from scratch. |
| `dbt run --select state:modified+` | Slim CI — runs only changed models and their dependents. |

**`dbt build` is the preferred production command.** It ensures tests pass alongside models and the DAG order is respected across all artifact types.

```bash
# typical prod run
dbt build --target prod

# slim CI run
dbt build --select state:modified+ --defer --state ./prev_artifacts/
```

`--defer` + `--state` tells dbt: "for models I'm not running, reference the previous production run's outputs rather than failing." This means you can test changed models in CI without running the whole 200-model graph.

---

## 13. Packages — dbt_utils

Add packages in `packages.yml`:

```yaml
packages:
  - package: dbt-labs/dbt_utils
    version: 1.3.0
```

```bash
dbt deps   # installs packages into dbt_packages/
```

### Key dbt_utils macros

| Macro | What it does | Example |
|---|---|---|
| `dbt_utils.surrogate_key([cols])` | Hashes a list of columns into a surrogate key | `{{ dbt_utils.surrogate_key(['order_id', 'line_item_id']) }}` |
| `dbt_utils.date_spine(...)` | Generates a table of dates between two dates | Use in dim_date or for spine-joining time series |
| `dbt_utils.pivot(...)` | Generates pivot SQL dynamically | Turns rows into columns without hardcoding values |
| `dbt_utils.get_column_values(...)` | Returns distinct values of a column as a list | Use in for-loops to generate dynamic SQL |
| `dbt_utils.star(...)` | `SELECT *` minus excluded columns | Avoid selecting columns you want to drop |
| `dbt_utils.union_relations([...])` | Unions a list of models/sources | Multi-region tables with identical schemas |
| `dbt_utils.safe_divide(n, d)` | Division that returns null instead of divide-by-zero | Revenue metrics |
| `dbt_utils.generate_surrogate_key` | Alias for `surrogate_key` in older versions | |

```sql
-- example: surrogate key
select
    {{ dbt_utils.surrogate_key(['customer_id', 'order_date']) }} as sk,
    customer_id,
    order_date,
    total_inr
from {{ ref('fct_orders') }}
```

```sql
-- example: date_spine for a calendar table
{{ dbt_utils.date_spine(
    datepart="day",
    start_date="cast('2020-01-01' as date)",
    end_date="cast('2030-12-31' as date)"
) }}
```

---

## 14. apollo: 200+ Models on Aurora Postgres via Step Functions

### Context

apollo is Goldman Sachs's dbt warehouse: 200+ dbt models on Aurora Postgres, orchestrated entirely by AWS Step Functions — not dbt Cloud. This is a common real-world setup and interviewers will probe it.

### Running dbt outside dbt Cloud

dbt Cloud is optional. The dbt CLI is a Python package. You can run it anywhere Python runs.

**The apollo setup:**
- dbt runs as an ECS Fargate task.
- Step Functions triggers the ECS task, passing the command as an environment variable or ECS override.
- Credentials come from AWS Secrets Manager → injected as env vars into the container.

```
Step Functions state machine
    → ECS RunTask (Fargate)
        → Docker image: python:3.11 + dbt-postgres installed
        → CMD: dbt build --target prod --profiles-dir /app --project-dir /app
        → Env: DBT_HOST, DBT_USER, DBT_PASSWORD from Secrets Manager
```

**profiles.yml for ECS (reads env vars, never hardcoded secrets):**

```yaml
# profiles.yml (baked into the Docker image or mounted via SSM)
apollo:
  target: "{{ env_var('DBT_TARGET', 'dev') }}"
  outputs:
    prod:
      type: postgres
      host: "{{ env_var('DBT_HOST') }}"
      user: "{{ env_var('DBT_USER') }}"
      password: "{{ env_var('DBT_PASSWORD') }}"
      port: 5432
      dbname: analytics
      schema: dbt_prod
      threads: 8
    dev:
      type: postgres
      host: localhost
      user: bharath
      password: "{{ env_var('DBT_DEV_PASSWORD', '') }}"
      port: 5432
      dbname: analytics_dev
      schema: "dbt_{{ env_var('DBT_USER', 'dev') }}"
      threads: 4
```

**threads:** Number of models dbt runs in parallel. 8 threads = 8 concurrent DB connections. For Aurora Postgres, tune this to your `max_connections` limit and instance size. Too high → connection exhaustion. Too low → slow runs.

### Slim CI with manifest.json

The problem: you have 200 models. A PR changes 3 models. Running all 200 in CI wastes 20 minutes.

**Slim CI pattern:**

```bash
# In CI pipeline (GitHub Actions / CodeBuild):

# Step 1: download the previous production manifest
aws s3 cp s3://apollo-artifacts/manifest.json ./prod_manifest/manifest.json

# Step 2: run only changed models and their dependents
dbt build \
  --select state:modified+ \
  --defer \
  --state ./prod_manifest/ \
  --target ci

# Step 3: on merge to main, run full build and upload new manifest
dbt build --target prod
aws s3 cp ./target/manifest.json s3://apollo-artifacts/manifest.json
```

`--defer`: for models NOT selected by `state:modified+`, dbt uses the prod environment's compiled outputs. So your CI run for `fct_revenue` can still reference `dim_customers` from prod without having to build it.

`state:modified+`: the `+` suffix means "also run all downstream dependents of modified models". So if you change `stg_gl_transactions`, dbt automatically runs all 15 models downstream of it.

### Keeping 200+ models maintainable

**1. Strict layer discipline.** Every model knows its layer: staging (stg_), intermediate (int_), mart (fct_ / dim_). BI tools only read marts. Never ref a mart from staging.

**2. One schema per domain.** `finance/`, `risk/`, `operations/` — mirrors team ownership. Each domain's models live in their own folder, own schema, own owner YAML field.

**3. YAML documentation is mandatory.** Every mart column has a description. Every model has an `owner` field in its meta block. Run `dbt docs generate` in CI and flag models without descriptions.

```yaml
models:
  - name: fct_pnl
    description: "Daily P&L aggregated by trading desk."
    meta:
      owner: quantitative-analytics
      sla_minutes: 60
    columns:
      - name: desk_id
        description: "Trading desk identifier."
        tests:
          - not_null
          - relationships:
              to: ref('dim_desks')
              field: desk_id
```

**4. Tags for selective runs.** Tag models by domain or run frequency.

```yaml
{{ config(tags=['finance', 'daily']) }}
```

```bash
dbt run --select tag:finance
dbt run --select tag:daily
```

In Step Functions: the morning state machine runs `tag:daily`. The hourly state machine runs `tag:hourly`. One project, multiple orchestration schedules.

**5. Variables for environment-aware filtering.** Dev runs process 7 days. Prod runs process full history.

```yaml
# dbt_project.yml
vars:
  lookback_days: 7   # override in prod: dbt run --vars '{"lookback_days": 365}'
```

```sql
{% if is_incremental() %}
    where event_date >= dateadd(day, -{{ var('lookback_days') }}, current_date)
{% endif %}
```

**6. Singular tests for high-stakes business rules.** For apollo (financial data, compliance), add singular tests that enforce business invariants: P&L shouldn't flip sign without a corresponding trade, fee totals should reconcile against source system totals.

### Step Functions orchestration pattern

```
Step Functions State Machine (daily, 06:00 IST)
    |
    ├── CheckSourceFreshness
    │       Task: ECS → dbt source freshness
    │       On failure → SNS alert, abort
    |
    ├── RunDbtBuild
    │       Task: ECS → dbt build --target prod --select tag:daily
    │       On failure → SNS alert, retry once
    |
    ├── UploadManifest
    │       Task: Lambda → aws s3 cp target/manifest.json s3://artifacts/
    |
    └── NotifySuccess
            Task: SNS → Slack channel
```

Catch block on every ECS task state:

```json
"Catch": [{
    "ErrorEquals": ["States.ALL"],
    "Next": "NotifyFailure",
    "ResultPath": "$.error"
}]
```

**In interviews:** "apollo runs dbt purely through the CLI — no dbt Cloud. ECS Fargate gives us a stateless, repeatable execution environment. Step Functions gives us retry logic, failure routing, and observability without managing an Airflow cluster. The manifest stored in S3 enables slim CI — PRs only rebuild what changed."

### State / manifest details

`manifest.json` fields relevant to operations:

```json
{
  "metadata": {
    "dbt_version": "1.8.2",
    "generated_at": "2026-06-02T01:00:00Z",
    "env": {"DBT_TARGET": "prod"}
  },
  "nodes": {
    "model.apollo.fct_pnl": {
      "unique_id": "model.apollo.fct_pnl",
      "compiled_code": "select ...",
      "depends_on": {"nodes": ["model.apollo.stg_trades"]},
      "config": {"materialized": "incremental"},
      "checksum": {"name": "sha256", "checksum": "abc123..."}
    }
  }
}
```

dbt uses the `checksum` of each node's compiled SQL to detect changes. `state:modified` compares these checksums between the prod manifest (previous run) and the current project.

---

## 15. Hands-on: Run dbt Against Local Postgres

Quick setup for local practice — mirrors how apollo's dev target works.

```bash
# 1. create a virtualenv and install dbt
python -m venv .venv && source .venv/bin/activate
pip install dbt-postgres==1.8.2

# 2. start a local Postgres (Docker)
docker run -d \
  --name dbt-postgres \
  -e POSTGRES_USER=bharath \
  -e POSTGRES_PASSWORD=secret \
  -e POSTGRES_DB=analytics \
  -p 5432:5432 \
  postgres:15

# 3. initialise a project
dbt init apollo_local
# answer prompts: postgres, localhost, 5432, bharath, secret, analytics, public, 4 threads

# 4. test the connection
cd apollo_local
dbt debug

# 5. create a seed and a simple model
mkdir -p seeds models/staging models/marts

# seeds/country_codes.csv  (create with 3 rows as shown in section 8)

# models/staging/stg_country_codes.sql
# select * from {{ ref('country_codes') }}

# 6. run
dbt seed
dbt run
dbt test

# 7. generate and serve docs
dbt docs generate
dbt docs serve   # http://localhost:8080
```

**`dbt debug` output to verify:**

```
Connection:
  host: localhost
  port: 5432
  user: bharath
  database: analytics
  schema: public
  All checks passed!
```

---

## 16. Q&A — Common Interview Questions

**Q: What's the difference between `dbt run` and `dbt build`?**

`dbt run` executes models only. `dbt build` runs seeds → models → snapshots → tests in DAG order. In production, use `dbt build` — it guarantees tests pass alongside models and doesn't require separate commands.

---

**Q: How do you handle schema changes on an incremental model?**

Run `dbt run --full-refresh --select <model>`. This drops and rebuilds the table from scratch. For planned schema changes (adding a column), this is safe. For breaking changes (renaming/dropping a column), you need to update all downstream models first, then full-refresh. In apollo, we do a full-refresh in the CI pipeline when the compiled SQL for an incremental model changes structurally.

---

**Q: What happens if `is_incremental()` returns false?**

The `where` clause inside `{% if is_incremental() %}` is skipped entirely. dbt executes the full SELECT without filtering, then creates the table from scratch (or drops and recreates). This is the full-refresh path.

---

**Q: How do you test referential integrity across 200 models?**

Every foreign key column in mart models has a `relationships` test pointing to the dimension it references. These run as part of `dbt build`. In apollo, we also have singular tests that do cross-model reconciliation: "the sum of `fct_pnl.gross_pnl` must equal the sum of `fct_trade_legs.pnl` for the same desk and date."

---

**Q: How do you avoid rebuilding all 200 models on every CI run?**

Slim CI using `state:modified+` and `--defer`. The prod manifest is stored in S3. CI downloads it, runs only changed models and their dependents, and defers unselected model references to prod. This turns a 20-minute full run into a 2–3 minute incremental CI run.

---

**Q: What's the difference between snapshot `timestamp` and `check` strategies?**

`timestamp` uses a column (like `updated_at`) that the source system maintains. It's reliable and cheap — dbt just compares one column. `check` compares the listed columns' values between the current snapshot state and the source. Use `check` when the source has no reliable `updated_at`. Avoid `check_cols='all'` on wide tables — it's expensive.

---

**Q: How do you run dbt on a schedule without dbt Cloud?**

Many ways. In apollo: ECS Fargate task triggered by Step Functions on a cron schedule. Alternatives: Airflow `BashOperator` calling `dbt build`, a Lambda running `subprocess.run(['dbt', 'build'])` for small projects (under 30 models), or GitHub Actions on a schedule. The dbt CLI is just a Python executable — it runs anywhere Python runs.

---

**Q: What is `{{ this }}` in a dbt model?**

`{{ this }}` is a Jinja object that resolves to the fully-qualified name of the current model's table in the warehouse (e.g. `analytics_db.dbt_prod.fct_orders`). Used in incremental models to query the model's own existing data — most commonly in the `is_incremental()` filter: `where updated_at > (select max(updated_at) from {{ this }})`.

---

**Q: How do you handle multi-environment deploys (dev vs prod)?**

`target.name` in Jinja resolves to the profile target being used. Common patterns:
- Filter dev runs to the last 7 days using `{% if target.name != 'prod' %}`.
- Write to different schemas: dev uses `dbt_bharath`, prod uses `dbt_prod`.
- Different thread counts per target.
- Variables overridden per run: `dbt run --vars '{"lookback_days": 365}'`.

In apollo, dev runs automatically filter to 30 days of data so engineers aren't reprocessing years of financial history during development.

---

**Q: What is an ephemeral model and when would you avoid it?**

Ephemeral models are compiled as CTEs and injected into whatever model references them — no table or view is created in the DB. Avoid them when: (a) multiple models reference the same ephemeral model (dbt inlines it as a CTE in each, duplicating the SQL), (b) you want to run tests directly on the intermediate result, or (c) the CTE is expensive and you'd benefit from materializing it once.

---

**Q: How do you document and communicate 200 models to a new team member?**

`dbt docs generate` + `dbt docs serve` gives a full lineage graph and column-level documentation. The key is enforcing documentation at the mart layer (descriptions mandatory in CI), tags for domain grouping, and a clear layer convention (stg → int → marts). In apollo, we also use exposures so any engineer can see which dashboards and Step Function pipelines depend on a given model before making changes.

---

**Q: How would you diagnose a dbt model that's running slowly?**

1. Run `dbt compile --select <model>` and inspect the compiled SQL in `target/compiled/`.
2. `EXPLAIN ANALYZE` the compiled SQL directly in Postgres to find missing indexes, sequential scans, or bad join order.
3. Check the incremental filter — is `is_incremental()` filtering correctly? A missing or wrong filter causes full table scans.
4. Check `threads` in profiles.yml — if it's set too low, models run serially.
5. Check if upstream ephemeral models are expanding to huge CTEs.

In apollo, Aurora Postgres Performance Insights shows which queries are consuming the most DB time — cross-reference with the dbt run logs to identify the slow model.
