# Hands-on: Databricks Platform

Runs on **Databricks Free Edition** (sign up at databricks.com — the successor to Community Edition; covers Unity Catalog, serverless SQL, notebooks, Jobs, and enough DLT to practice). No cloud account or bill required.

Goal: touch every Databricks-specific surface from [doc 15](../../docs/15_databricks_platform.md) at least once, so "mandatory Databricks" is a hands-on claim, not a reading claim. Pairs with the Delta internals you already drilled in [doc 11](../../docs/11_lakehouse_table_formats.md).

## Setup
- [ ] Create a Free Edition workspace; note whether you get serverless compute.
- [ ] Create a Unity Catalog catalog + schema (e.g. `prep.lab`).
- [ ] Connect a Git repo via Databricks Repos (optional, mirrors real workflow).

## Exercises (in order)

### 1. Cluster & runtime basics
- [ ] Start a cluster (or serverless); note the DBR version and whether Photon is on.
- [ ] Run a small DataFrame query; open the Spark UI / query profile and **find where Photon shows in the plan**.
- [ ] Write one line that Photon does NOT accelerate (e.g. a Python UDF) and confirm the plan falls back.

### 2. Medallion pipeline — Bronze → Silver → Gold (core exercise)
- [ ] **Bronze:** ingest raw files from a sample dataset into a Delta table (try **Auto Loader** / `cloudFiles` if available; else a batch read). Keep it raw/append.
- [ ] **Silver:** clean + dedupe + conform types; `MERGE` an update batch to prove upserts.
- [ ] **Gold:** an aggregate/business table a BI query would hit.
- [ ] Register all three as **managed tables in Unity Catalog** (`prep.lab.*`).

### 3. Unity Catalog governance
- [ ] Compare a **managed vs external** table (drop each, observe what happens to the data).
- [ ] Grant SELECT on the gold table to a group/another principal; revoke it.
- [ ] Open the **lineage** view for the gold table — confirm it traces back to bronze.

### 4. Delta maintenance (ties to doc 11)
- [ ] Run `OPTIMIZE` (+ liquid clustering or Z-Order) and `VACUUM` on silver.
- [ ] Do a `DESCRIBE HISTORY` and a time-travel query (`VERSION AS OF`).

### 5. Jobs / Workflows
- [ ] Turn the medallion notebooks into a multi-task **Job** with bronze→silver→gold dependencies.
- [ ] Run it on a **job cluster** (not all-purpose); note the cost/lifecycle difference.
- [ ] Add a retry + a failure alert.

### 6. Delta Live Tables (if available on Free Edition)
- [ ] Rebuild the silver→gold step as a small **DLT pipeline** (SQL or Python).
- [ ] Add an **expectation** (`EXPECT ... ON VIOLATION DROP`) and feed it a bad row to see it act.

### 7. Databricks SQL
- [ ] Create a **SQL Warehouse**, query the gold table, build a one-tile dashboard.

## Done when
- [ ] You can whiteboard the medallion pipeline naming the exact Databricks components at each layer.
- [ ] You can answer the doc 15 sample questions from memory, especially: what Databricks adds over EMR, where ACID comes from (Delta) vs governance (UC), and job vs all-purpose cost.
