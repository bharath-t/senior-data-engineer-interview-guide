# 15 — Databricks Platform

> **How to use this doc:** This is the **platform layer**, not a Spark re-teach — you already have Spark cold ([07 Spark Internals](07_spark_internals.md)) and Delta internals ([11 Lakehouse Table Formats](11_lakehouse_table_formats.md)). Read the keyword table for a 60-second warm-up, then drill the concepts that differ from open-source Spark/EMR: the runtime (Photon), Unity Catalog, Jobs/Workflows, DLT, SQL Warehouses, and cluster/cost model. The scenarios and sample Q&A are the highest-yield parts for a "mandatory Databricks" screen. Hands-on lab runs on **Databricks Free Edition** (`hands_on/databricks/`) — no cloud bill.

---

> ### THE GOLDEN RULE
> Databricks is **not "managed Spark."** It's an optimized Spark runtime (**Photon**) wrapped in a platform: orchestration (Jobs/DLT), governance (**Unity Catalog**), and serverless SQL (**SQL Warehouses**), over a **lakehouse** (Delta on object storage).
> Two things people conflate — keep them separate: **Delta Lake = the table format** (where ACID/time-travel come from). **Unity Catalog = the governance catalog** (namespace, access control, lineage). Different layers, different interview answers.

---

> **How this doc relates to the others:** [07 Spark Internals](07_spark_internals.md) is the execution engine — this doc does NOT re-explain shuffles/catalyst/AQE; it only covers what Photon and the Databricks Runtime add on top. [11 Lakehouse Table Formats](11_lakehouse_table_formats.md) owns Delta internals (`_delta_log`, OPTIMIZE, Z-Order, liquid clustering, deletion vectors) — reference it, don't repeat. [17 DE System Design](17_de_system_design_framework.md) covers where a lakehouse fits in a pipeline. [14 AWS Refresher](14_aws_refresher.md) has the EMR/Redshift comparison points. This doc is **the Databricks-specific platform surface** an interviewer probes when the JD says "mandatory Databricks."

---

## Table of Contents

1. [Keywords — Quick Reference](#keywords--quick-reference)
2. [Detailed Definitions + Examples](#detailed-definitions--examples)
   - 1. What Databricks Is (and the EMR/Snowflake framing)
   - 2. Architecture: Control Plane vs Compute Plane
   - 3. Databricks Runtime & Photon
   - 4. Clusters: All-purpose vs Job vs Serverless; autoscaling & cost
   - 5. Unity Catalog (governance, 3-level namespace, lineage)
   - 6. Delta Lake on Databricks (what's Databricks-specific vs doc 11)
   - 7. Jobs & Workflows (orchestration)
   - 8. Delta Live Tables (DLT) — declarative pipelines
   - 9. Databricks SQL & SQL Warehouses
   - 10. Medallion Architecture (bronze/silver/gold)
   - 11. Cost & performance levers
3. [Scenarios](#scenarios)
4. [Sample Interview Questions](#sample-interview-questions)

---

## Keywords — Quick Reference

| Keyword | One-line definition |
|---|---|
| **Lakehouse** | Data-lake storage (object store + Delta) with warehouse features (ACID, governance, BI) — Databricks' core positioning |
| **Databricks Runtime (DBR)** | Databricks' optimized, versioned Spark distribution + libraries; includes Photon, Delta, tuned defaults |
| **Photon** | Vectorized C++ query engine that replaces the JVM execution path for big speedups on SQL/DataFrame workloads |
| **Control plane** | Databricks-managed layer: web UI, notebooks, job scheduler, cluster manager, metastore service |
| **Compute plane** | Where clusters actually run and read data; **classic** = in your cloud account/VPC, **serverless** = in Databricks' account |
| **Unity Catalog (UC)** | Cross-workspace governance: 3-level `catalog.schema.table` namespace, access control, lineage, audit, data discovery |
| **Metastore (UC)** | Top-level UC container per region that holds catalogs and manages access; replaces per-workspace Hive metastore |
| **All-purpose cluster** | Interactive cluster for notebooks/exploration; stays up, shared, more expensive |
| **Job cluster** | Ephemeral cluster spun up for one job run and torn down after — cheaper, isolated |
| **Serverless (SQL/compute)** | Databricks-hosted, instantly-available compute; no cluster to manage, per-second billing |
| **DBU (Databricks Unit)** | Databricks' unit of processing consumption — the thing you're billed on, on top of raw cloud VM cost |
| **Job / Workflow** | Databricks-native orchestration: tasks (notebook/JAR/SQL/DLT), dependencies, schedules, retries, alerts |
| **Delta Live Tables (DLT)** | Declarative pipeline framework: define tables as SQL/Python, DLT manages dependencies, incremental refresh, data quality **expectations** |
| **Expectations (DLT)** | Declarative data-quality constraints on DLT tables (`EXPECT ... ON VIOLATION DROP/FAIL`) |
| **SQL Warehouse** | Serverless (or classic) SQL compute endpoint for BI/dashboards over lakehouse tables |
| **Medallion architecture** | Bronze (raw) → Silver (cleaned/conformed) → Gold (business/aggregate) layering pattern |
| **Auto Loader** | Incremental file ingestion from object storage (`cloudFiles`), schema inference/evolution, exactly-once |
| **Managed vs external table** | Managed = UC owns data lifecycle (drop deletes data); external = UC governs metadata, data lives at your path |
| **Databricks Repos** | Git integration for notebooks/code inside the workspace |
| **Liquid clustering / OPTIMIZE / VACUUM** | Delta layout & maintenance — see [11](11_lakehouse_table_formats.md); called out here because they're run/scheduled as Databricks jobs |

---

## Detailed Definitions + Examples

### 1. What Databricks Is (and the EMR/Snowflake framing)
- **Elevator answer:** managed lakehouse platform = optimized Spark runtime + orchestration + governance + serverless SQL over Delta on object storage.
- **vs EMR:** EMR gives you managed *compute* (you still assemble orchestration, catalog, BI). Databricks bundles the whole stack + Photon + Unity Catalog.
- **Myth-buster (important):** **EMR + Spark + Glue Catalog *can* build a Delta lakehouse** — Delta/Iceberg/Hudi are open-source and run on any Spark, and `MERGE`/time-travel/ACID all work there. So Databricks isn't *required* for a lakehouse; it's **buy-vs-build**. The Databricks value is: Photon speedups, Unity Catalog governance, managed clusters/DLT, less setup and fewer failure modes — at a higher, DBU-based price. DIY on EMR is cheaper but more tech work, maintenance, and error-prone. **Delta ≠ Databricks-only** — don't say that in an interview.
- **vs Snowflake:** Snowflake is warehouse-first (SQL/BI, closed storage), Databricks is lakehouse-first (open Delta, Spark + ML + SQL). Convergence: Snowflake adding lake features, Databricks adding SQL Warehouses. *[fill: when you'd pick each]*

### 2. Architecture: Control Plane vs Compute Plane
- Control plane (Databricks account) vs compute/data plane (classic = your VPC/S3, serverless = Databricks' account). *[fill: what lives where, why "data never leaves your account" matters for security questions]*
- Where credentials/keys live; how a notebook command reaches a cluster reaches S3. *[fill]*

### 3. Databricks Runtime & Photon
- DBR = versioned Spark + Delta + libs + tuned config. LTS versions. *[fill]*
- **Photon**: vectorized C++ engine, when it kicks in (SQL/DataFrame, not arbitrary UDFs/RDD), how to tell it's active in the query plan. *[fill: what it does NOT accelerate]*
- **Photon vs Catalyst/AQE — different layers, not competitors (common interview trap):** **Catalyst** (query planning/optimization) and **AQE** (runtime replan for skew/partition sizes) still run *under* Photon. Photon replaces only the **execution** layer — native vectorized C++ instead of JVM row-at-a-time, no JVM GC pauses. So the stack is: **Catalyst/AQE = planning → Photon (or JVM) = execution.** Photon accelerates scans/joins/aggregations on SQL/DataFrame; it **falls back to the JVM** for unsupported ops (many Python UDFs, RDD APIs). It is *not* a replacement for the optimizer.

### 4. Clusters: types, autoscaling, cost
- All-purpose vs job vs serverless — pick by use case and cost. *[fill: table]*
- Autoscaling, spot/on-demand mix, auto-termination. DBU billing model = DBUs × rate + underlying VM cost. *[fill: cheapest way to run a scheduled ETL = job cluster/serverless, not all-purpose]*

### 5. Unity Catalog
- 3-level namespace `catalog.schema.table`; metastore per region; managed vs external tables/volumes. *[fill]*
- Access control (grants), data lineage, audit, discovery. Replaces legacy Hive metastore. *[fill: "how do you govern access across teams" → UC]*

### 6. Delta Lake on Databricks
- Points to [11](11_lakehouse_table_formats.md) for format internals. Databricks-specific: liquid clustering, deletion vectors, predictive optimization, `OPTIMIZE`/`VACUUM` as scheduled jobs. *[fill: only the Databricks deltas]*

### 7. Jobs & Workflows
- Multi-task jobs, dependencies (DAG), retries, alerts, schedules; task types (notebook, JAR, Python, SQL, DLT). *[fill: vs Airflow — when you'd still use Airflow (doc 09)]*

### 8. Delta Live Tables (DLT)
- Declarative: define the target tables, DLT figures out order + incremental refresh. Streaming vs materialized tables. **Expectations** for data quality. *[fill: DLT vs plain notebook + Jobs — the tradeoff]*

### 9. Databricks SQL & SQL Warehouses
- Serverless SQL endpoints, dashboards/alerts, BI-tool connectivity. *[fill: warehouse sizing, when to use vs a cluster]*

### 10. Medallion Architecture
- Bronze/silver/gold; where Auto Loader, DLT, and gold aggregates fit. *[fill: map to a concrete pipeline]*

### 11. Cost & performance levers
- Job vs all-purpose, serverless, auto-termination, Photon, liquid clustering, right-sizing, spot. *[fill: "how would you cut Databricks cost" checklist]*

---

## Scenarios
*[fill — 3-4 senior scenarios, e.g.:]*
1. Design a medallion pipeline ingesting CDC files from S3 → bronze/silver/gold with UC governance. Which components?
2. A scheduled ETL runs on an all-purpose cluster and cost is high — what do you change?
3. Team wants row/column-level access control across two workspaces — how?
4. When would you reach for DLT vs Jobs + notebooks vs Airflow?

## Sample Interview Questions
*[fill — with crisp answers:]*
1. What does Databricks add over open-source Spark on EMR?
2. Where does ACID come from — Delta or Unity Catalog? (→ Delta; UC = governance)
3. Control plane vs compute plane — what runs where, and why does it matter for security?
4. All-purpose vs job cluster — cost implications for a nightly ETL?
5. What is Photon and what does it *not* accelerate?
6. Explain the medallion architecture and where DLT expectations fit.
7. How do you govern table access across teams/workspaces?
8. Databricks vs Snowflake — when would you pick each?
