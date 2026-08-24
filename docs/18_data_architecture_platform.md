# 18 — Data Architecture & Platform

**How to use this doc:** The senior/lead DE differentiator is **platform & architecture thinking** — designing the *system that produces data reliably for many teams*, not just one pipeline. Every senior loop (Amazon, Netflix, Uber, Meta) probes some of this; it's also the "bit of architecture/platform" layer this repo was missing. Read it as the connective tissue above the tool-specific docs: it's *what* you're building and *why*, where [07](07_spark_internals.md)/[09](09_airflow_internals.md)/[11](11_lakehouse_table_formats.md) are *how*.

> Pairs with [17 DE System Design](17_de_system_design_framework.md) (the design *process*) — this doc is the *components and concerns* a platform-level answer must cover. AWS-grounded throughout (your stack).

---

## Table of Contents
1. [Reference Data Platform Architecture](#1-reference-data-platform-architecture)
2. [Data Governance, Catalog & Lineage](#2-data-governance-catalog--lineage)
3. [Data Contracts & Schema Management](#3-data-contracts--schema-management)
4. [Data Quality as a System](#4-data-quality-as-a-system)
5. [Observability & SLAs](#5-observability--slas)
6. [Multi-Tenancy & Cost (FinOps)](#6-multi-tenancy--cost-finops)
7. [Centralized vs Lakehouse vs Data Mesh](#7-centralized-vs-lakehouse-vs-data-mesh)
8. [Metadata-Driven Pipelines (Control Plane)](#8-metadata-driven-pipelines-control-plane)
9. [Interview Cheat Lines](#9-interview-cheat-lines)

---

## 1. Reference Data Platform Architecture

The layered model to draw on the whiteboard. Every component is a place to discuss tradeoffs.

```
Sources ─▶ Ingestion ─▶ Storage (lake) ─▶ Processing ─▶ Serving ─▶ Consumption
 apps      batch:        S3 +              Spark/EMR     Redshift/    BI (QuickSight)
 DBs       Glue/DMS      open table        dbt           Athena       ML feature store
 events    stream:       format            (transform)   serving DB   reverse-ETL
 SaaS      Kinesis/MSK   (Iceberg/Delta)                              data products
```

- **Ingestion** — batch (Glue, DMS, Airbyte) vs streaming (Kinesis/MSK/Kafka). CDC for databases. Schema-on-read vs schema-on-write.
- **Storage** — S3 data lake + an **open table format** (Iceberg/Delta/Hudi — [11](11_lakehouse_table_formats.md)) for ACID, time travel, schema/partition evolution.
- **Medallion layering** — **Bronze** (raw, immutable) → **Silver** (cleaned, conformed, deduped) → **Gold** (business-level marts/metrics). Each layer is a contract boundary.
- **Processing** — Spark/EMR for heavy transforms, dbt for SQL modeling, streaming engines for low-latency.
- **Serving** — warehouse (Redshift/Athena) for analytics, low-latency store for apps, feature store for ML.
- **Orchestration** cross-cuts everything (Airflow/Step Functions — [09](09_airflow_internals.md)).

**Batch + streaming together** = Lambda (dual path) vs **Kappa** (single stream, replay) — see [17](17_de_system_design_framework.md).

---

## 2. Data Governance, Catalog & Lineage

At platform scale, *finding and trusting* data is the hard part. Governance is what makes a lake not a swamp.

- **Catalog / discovery** — a searchable registry of datasets, owners, schemas, freshness (AWS Glue Data Catalog; Amundsen/DataHub/OpenMetadata; Unity Catalog). "Who owns this table, what's its grain, when did it last load?"
- **Lineage** — column/table-level provenance: where data came from, what transforms it, who consumes it. Powers **impact analysis** ("if I change this column, what breaks?") and root-causing bad data.
- **Access control & security** — IAM, Lake Formation (fine-grained table/column/row grants), encryption at rest/in transit, tokenization of PII.
- **PII / compliance** — data classification, **GDPR/CCPA** (right-to-be-forgotten → why deletes/MERGE on a lake matter), retention policies, audit logs, data residency (governance by user location — a Netflix prompt).
- **Ownership** — every dataset has an owner and an SLA; no orphan tables.

---

## 3. Data Contracts & Schema Management

The senior question: *"How do producers change schemas without breaking 50 downstream consumers?"* The answer is **contracts + a registry**, not hope.

- **Data contract** — an explicit, versioned agreement between a producer and its consumers: schema, semantics, SLAs, ownership. Shifts the break-point *left* (CI fails the producer, not the consumer at 3am).
- **Schema registry** — central schema store (Confluent Schema Registry, Glue Schema Registry) enforcing **compatibility modes**:
  - **Backward** — new schema reads old data (safe to *add optional* fields). Most common.
  - **Forward** — old schema reads new data.
  - **Full** — both.
- **Safe vs breaking changes** — adding an optional/nullable column = safe; renaming/removing/retyping a column = breaking → needs versioning + migration window + consumer notice.
- **Enforcement** — validate schema in CI and at ingestion; **fail-fast and alert** on drift (the dejavu lesson). Open table formats give schema-evolution guarantees underneath.

---

## 4. Data Quality as a System

DQ at platform scale is automated checks + SLAs, not eyeballing.

**The DQ dimensions (name them):**

| Dimension | Question | Example check |
|---|---|---|
| **Completeness** | Is data missing? | row count vs source, null rate on key columns |
| **Accuracy** | Is it correct? | reconciliation vs source-of-truth totals |
| **Timeliness / freshness** | Is it on time? | last-loaded-at vs SLA |
| **Consistency** | Does it agree across systems? | cross-table/ cross-source totals match |
| **Uniqueness** | Duplicates? | PK uniqueness, dedup assertions |
| **Validity** | In-range/conformant? | enum/range/format checks, FK integrity |

- **Where checks run** — at ingestion (gate bad data early), post-transform (assertions), and pre-serving (don't publish bad marts). Tools: **dbt tests**, **Great Expectations**, Deequ, custom assertions; anomaly detection for the unknown-unknowns.
- **Circuit-breaking** — a failed critical check should **block promotion** of the bad partition, not just warn (the "shipped to deadline but not the bar" call).
- **Pre/post counts & reconciliation** — your dejavu pattern, generalized.

---

## 5. Observability & SLAs

Data observability = knowing your data is healthy *before* a consumer tells you. The **five pillars**:

1. **Freshness** — is it up to date?
2. **Volume** — did row counts swing unexpectedly?
3. **Schema** — did the structure change?
4. **Distribution** — are values in expected ranges (null rate, cardinality, mean)?
5. **Lineage** — what's upstream/downstream of the broken thing?

- **SLAs / SLOs** — define freshness & quality targets per dataset ("gold marts by 6am, 99% of days"), measure them, alert on breach. The "downstream says data is 6h stale and sometimes wrong" prompt is answered with: **SLAs + the five pillars + alerting on DQ checks + lineage for fast root-cause.**
- Tools: Monte Carlo / Bigeye / Soda style, or roll-your-own on metadata + CloudWatch alarms.

---

## 6. Multi-Tenancy & Cost (FinOps)

Senior/lead = you own the platform's **efficiency**, and "cost doubled — cut it without breaking SLAs" is a real round (Frugality).

- **Multi-tenancy** — isolating teams/clients on shared infra (Arcesium's per-client "pod in client VPC" is the extreme). Isolation by account/workspace/namespace; noisy-neighbor control; per-tenant quotas.
- **Cost attribution / chargeback / showback** — tag resources by team/pipeline so spend is visible and owned. You can't cut what you can't attribute.
- **Where data spend hides** (the taxonomy that *is* the Frugality signal):
  - **Compute** — over-provisioned clusters; on-demand vs **spot**; idle warehouses.
  - **Data scanned** — Athena/BigQuery bill per TB scanned → **partition pruning + columnar + only needed columns**.
  - **Storage** — untiered cold data → S3 lifecycle to IA/Glacier; small-file overhead.
  - **Reprocessing** — full refreshes that should be **incremental**; redundant pipelines.
- Validate each cut keeps the SLA before keeping it.

---

## 7. Centralized vs Lakehouse vs Data Mesh

The org-architecture question senior/staff DEs are expected to reason about.

| Pattern | Idea | Pros | Cons / when |
|---|---|---|---|
| **Centralized warehouse** | One team owns one warehouse | Consistent, governed, simple | Central team becomes a bottleneck at scale |
| **Lakehouse** | Lake + warehouse semantics on open formats (Iceberg/Delta) | One copy of data, ACID + BI + ML on it, cheap storage | Tooling maturity; still needs governance |
| **Data mesh** | **Domain teams own their data as products**; central team provides a self-serve platform + federated governance | Scales org-ally, removes the central bottleneck, clear ownership | Governance/standards hard to enforce; over-applied at small scale |

**Data-as-a-product** (the mesh principle worth knowing): each domain publishes discoverable, documented, SLA-backed, quality-checked datasets with a clear owner — exactly the contract + catalog + DQ + SLA pieces above, pushed to domains. **Don't over-recommend mesh** — it's for large multi-domain orgs; a single team is better off centralized. Knowing *when not to* is the senior signal.

---

## 8. Metadata-Driven Pipelines (Control Plane)

> **When this comes up:** "How would you design an ingestion / bronze→silver→gold pipeline?" — and the interviewer keeps steering toward *"what metadata would you capture, and why?"* (HTC Global asked exactly this). The senior answer is: **the pipeline is generic code driven by metadata rows.** Onboard a new source = insert config rows, **zero code change**. Below are the control tables, sample schemas, and the *why* for each.

**The core idea to say out loud:** *"I make the pipeline metadata-driven — a source registry, a watermark table keyed on the source's own monotonic column (not run-date), a job_runs audit table for restartability + concurrency guard + lineage, and a column-mapping table for schema drift. Onboarding a source is a config insert, not a code change."*

### 8.1 Source / ingestion config — the registry

```
source_config
  source_id, source_table, target_table, layer,
  load_type            -- full | incremental | cdc
  watermark_column,    -- e.g. updated_ts / id / _lsn
  watermark_type,      -- timestamp | id | lsn
  primary_key,         -- for merge/dedupe
  partition_column,    -- e.g. ingestion_date / event_date
  active_flag, schedule, connection_ref
```
**Why:** one row per source drives extraction generically. `load_type` + `watermark_column` tell the job *how* to pull. Adding a source is a config insert.

### 8.2 Watermark table — and the run-date trap

```
watermark
  table_name, last_watermark_value, watermark_type,
  last_run_id, updated_at
```
**Why / the senior nuance:** incremental loads pull `WHERE watermark_col > last_watermark`. **Using `run_date` as the watermark (the Amazon habit) breaks when data arrives late or is backdated** (source `updated_ts` < today → the run-date window misses it), or when you need to reprocess a historical window. The robust pattern: watermark = **`MAX(source monotonic column) actually loaded`** — an `updated_ts`, an auto-increment `id`, or a CDC **LSN/SCN**. Store the *source's* max, **not** wall-clock run time. **Advance the watermark only after `job_runs` shows success** — so a mid-run failure can't corrupt it and silently drop data.

### 8.3 Job runs / audit table — the one interviewers push on

```
job_runs
  run_id, table_name, layer,
  status,              -- running | success | failed
  start_time, end_time,
  watermark_from, watermark_to,   -- exact window this run covered
  rows_read, rows_written,
  error_message, triggered_by
```
**Why — it does four jobs at once:**
1. **Restartability / idempotency** — on retry, check last status: skip if `success`, resume the same `watermark_from→to` window if `failed`. No double-load.
2. **Concurrency guard** — before starting, verify no row is `running` for this table → prevents two jobs clobbering the same target (the [dbt-concurrency](10_dbt_deep_dive.md) / same-model race).
3. **Audit & lineage** — every run records exactly what window + row counts it processed. Answers "why is Tuesday's data missing."
4. **SLA / observability** — durations, failure rates, alerting (feeds the [§5](#5-observability--slas) five pillars).

### 8.4 Column / schema mapping — schema-drift handling

```
column_mapping   (a.k.a. bronze_silver_mapping)
  source_table, target_table,
  src_col, tgt_col, src_dtype, tgt_dtype,
  transform_expr        -- cast / rename / derive, as data not code
```
**Why:** metadata-driven transforms + **schema drift**. Renames, casts, derived columns live as rows, not code. A new source column = a new mapping row → drives generic bronze→silver.

### 8.5 Compaction config — the small-file fix

```
compaction_config
  table_name, target_file_size_mb,   -- ~128–256 MB Parquet
  output_format, partition_strategy
```
**Why:** event/streaming ingestion into **bronze** produces **many tiny files** → slow silver reads. This config drives a compaction job (coalesce + repartition by `event_date`). Directly answers "how do you handle the small-file problem."

### 8.6 How it maps to the medallion layers

- **Landing / Bronze** — raw, **immutable, don't touch**; partition by `ingestion_date/hour`. Config: source_config + watermark.
- **Silver** — cleaned/conformed/deduped, partition by `event_date`; driven by column_mapping + compaction_config; **upsert** on `primary_key`.
- **Gold** — denormalized business marts (e.g. Redshift), built from silver; the serving layer.
- Every stage writes a `job_runs` row and advances `watermark` only on success.

---

## 9. Interview Cheat Lines

- "Let me frame the **platform in layers** — ingestion → lake (open table format) → medallion bronze/silver/gold → serving → consumption — then go deep where it matters."
- "Producers change schema safely via a **data contract + schema registry with backward compatibility**; breaking changes get a version + migration window. Validate in CI, fail-fast at ingestion."
- "For 'stale and sometimes wrong,' I'd put **SLAs + the five observability pillars** (freshness/volume/schema/distribution/lineage) with DQ checks that **circuit-break** bad partitions, and lineage for fast root-cause."
- "Data quality has six dimensions — completeness, accuracy, timeliness, consistency, uniqueness, validity — and I'd automate checks at ingestion, post-transform, and pre-serving."
- "Cost: I'd **attribute spend by pipeline/team first**, then attack the usual hiding places — over-provisioned compute, on-demand vs spot, **data scanned** (partition pruning), untiered storage, full-refresh-that-should-be-incremental."
- "Data mesh fits a large multi-domain org — domains own data as products on a self-serve platform with federated governance. For a single team, centralized is simpler; I wouldn't over-apply mesh."
- "I'd make the pipeline **metadata-driven**: a **source registry**, a **watermark table** keyed on the source's own monotonic column — `MAX(updated_ts)` / id / CDC LSN, **not run-date** so late/backdated rows aren't missed — a **job_runs** audit table for restartability + concurrency guard + lineage, and a **column-mapping** table for schema drift. Onboarding a source is a config insert, not a code change." (see [§8](#8-metadata-driven-pipelines-control-plane))
