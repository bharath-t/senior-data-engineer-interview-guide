# 11 — Lakehouse Table Formats & Physical Layout

> **How to use this doc:** Read the keyword table for a 60-second warm-up. Then drill the numbered concepts — the three formats (Delta, Iceberg, Hudi), the COW/MOR axis, and the physical-layout levers. The decision matrix and sample Q&A are the highest-yield parts for a senior round. Hands-on labs: **Delta** runs locally (`hands_on/lakehouse/`) for fast reps; and **all three run on AWS** — **Iceberg** (`hands_on/aws_iceberg/`, pure Athena SQL), **Hudi** (`hands_on/aws_hudi/`, Glue job + Athena), **Delta** (`hands_on/aws_delta/`, Glue job + Athena) — to expose the Glue-Catalog / engine-asymmetry truths a local lab hides. All three together stay **under ~$1** (tear down after). The three-format "what AWS actually lets you do" table is in `hands_on/aws_delta/README.md`.

---

> ### THE GOLDEN RULE
> An open table format is **metadata + a transaction log layered over Parquet files**. Everything that matters — ACID, time travel, schema/partition evolution, upserts — comes from that metadata layer, not the data files.
> There is no universally "best" format. **Delta, Iceberg, and Hudi solve the same problem with different metadata designs**; you pick based on engine ecosystem, write pattern (append vs upsert), and who governs the table.

---

> **How this doc relates to the others:** [07 Spark Internals](07_spark_internals.md) has the format comparison from Spark's read-path angle (pushdown, codegen) and the runnable partitioning/bucketing/small-files notebooks (`13`, `15`). [17 DE System Design](17_de_system_design_framework.md#10-step-4--storage--file-format) covers *which* format to pick inside a pipeline design and the no-ACID-Parquet problem. This doc goes deep on the **formats themselves** and the **physical layout** decisions. It does not re-explain row-vs-columnar or star-vs-snowflake — those are in [01](01_data_engineering.md#7-storage-tradeoff).

---

## Table of Contents

1. [Keywords — Quick Reference](#keywords--quick-reference)
2. [Detailed Definitions + Examples](#detailed-definitions--examples)
   - 1. Why Open Table Formats Exist
   - 2. The Shared Architecture (data files + metadata + atomic commit)
   - 3. Delta Lake
   - 4. Apache Iceberg
   - 5. Apache Hudi
   - 6. Copy-on-Write vs Merge-on-Read
   - 7. Schema & Partition Evolution
   - 8. Physical Layout: Partitioning, Bucketing, Z-Order, Liquid Clustering
   - 9. Small Files & Compaction
   - 10. Decision Matrix — Delta vs Iceberg vs Hudi
3. [Scenarios](#scenarios)
4. [Sample Interview Questions](#sample-interview-questions)

---

## Keywords — Quick Reference

| Keyword | One-line definition |
|---|---|
| **Open table format** | A spec that turns a directory of Parquet files into a transactional table via a metadata/log layer (Delta, Iceberg, Hudi) |
| **Lakehouse** | Data-lake storage (S3/ADLS + Parquet) with warehouse features (ACID, schema, time travel) via an open table format |
| **Transaction log** | The ordered record of commits that gives atomicity, isolation, and time travel — Delta `_delta_log`, Iceberg snapshots, Hudi timeline |
| **Optimistic concurrency (OCC)** | Concurrent writers proceed assuming no conflict; the loser of a commit race fails and retries — how all three serialize writes |
| **Snapshot / version** | An immutable point-in-time view of the table; the unit of time travel |
| **Time travel** | Query the table as of an older version or timestamp (`VERSION AS OF`, `TIMESTAMP AS OF`, snapshot-id) |
| **`_delta_log`** | Delta's metadata dir: ordered JSON commits + periodic Parquet checkpoints |
| **Checkpoint (Delta)** | A Parquet snapshot of log state written every ~10 commits so readers don't replay the whole JSON history |
| **Manifest / manifest list (Iceberg)** | Iceberg's metadata tree: `metadata.json` → manifest list → manifest files → data files |
| **Hidden partitioning (Iceberg)** | Partitioning by a transform (`days(ts)`, `bucket(16, id)`) stored in metadata — queries don't reference partition columns and you can evolve the spec |
| **Partition evolution** | Change a table's partitioning without rewriting existing data (Iceberg's signature feature) |
| **Timeline (Hudi)** | Hudi's ordered set of instants (commit, deltacommit, compaction, clean) describing all actions on the table |
| **Record-level index (Hudi)** | Index mapping record keys → file groups, enabling fast upserts — Hudi's specialty |
| **Copy-on-Write (COW)** | Updates rewrite whole data files → fast reads, write amplification |
| **Merge-on-Read (MOR)** | Updates append delta/log files merged at read time → fast writes, slower reads until compaction |
| **MERGE / UPSERT** | Insert-or-update by key in one atomic operation — the core write pattern for CDC and SCD |
| **Deletion vectors (Delta) / delete files (Iceberg)** | Mark rows deleted without rewriting the data file — a merge-on-read style delete |
| **Compaction / OPTIMIZE** | Rewrite many small files into fewer right-sized files; merges MOR delta files into base files |
| **Z-Order** | Multi-dimensional clustering that co-locates related values across several columns within files (Delta `OPTIMIZE ... ZORDER BY`) |
| **Liquid clustering** | Databricks Delta's adaptive, incremental clustering — replaces partitioning + Z-Order, tolerates skew and key changes |
| **VACUUM** | Physically delete data files no longer referenced by the log, past a retention window (Delta default 7 days) |
| **Write-Audit-Publish (WAP)** | Stage writes to a branch, validate, then atomically publish — enabled by Iceberg branching/tagging |

---

## Detailed Definitions + Examples

### 1. Why Open Table Formats Exist

A bare Parquet "table" is just a directory of files with no coordinator. The consequences (detailed in [17 §10](17_de_system_design_framework.md#10-step-4--storage--file-format)):

- **No ACID** — two concurrent writers to the same partition can overwrite each other; a job that fails mid-write leaves a half-written partition.
- **No atomic updates/deletes** — there is no row-level UPDATE/DELETE/MERGE; you rewrite whole partitions.
- **No schema enforcement or safe evolution** — adding/renaming a column is a guess-and-pray.
- **No time travel, no audit history** — you can't ask "what did this table look like yesterday."
- **Expensive file listing** — query planning must list every file/partition on object storage.

Open table formats fix all of these with a **metadata layer** that tracks which files belong to the table at each version, plus an atomic commit protocol. Same Parquet data files underneath — the intelligence is in the metadata.

---

### 2. The Shared Architecture (data files + metadata + atomic commit)

All three formats share the same three-part shape:

```
  Data files        Parquet (or ORC) — the actual rows, immutable once written
       ▲
  Metadata layer    tracks which data files are "live" at each version,
                    column stats (min/max) for file pruning, schema, partition spec
       ▲
  Atomic commit     a new version becomes visible only when one metadata pointer
                    flips atomically — readers always see a consistent snapshot
```

**Why this gives you everything:** a write produces new data files plus a new metadata version that *references* them; the table "switches" to the new version in a single atomic step. Readers pin a snapshot, so they never see a partial write. Concurrent writers race to commit; the loser **retries** against the new state (optimistic concurrency). Old versions remain referenced until cleaned up — that's free **time travel**. Column stats in the metadata enable **data skipping** (prune files without opening them).

The three formats differ in *how* they store this metadata, which drives their strengths:

| | Metadata design |
|---|---|
| **Delta** | Ordered JSON commit log (`_delta_log/*.json`) + Parquet checkpoints |
| **Iceberg** | Tree of pointers: `metadata.json` → manifest list → manifests → data files, with stats at each level |
| **Hudi** | A *timeline* of instants + a record-level **index** keyed by primary key |

---

### 3. Delta Lake

Origin: Databricks. Storage of choice on Databricks/Spark; now open-sourced (Linux Foundation).

**Metadata — `_delta_log/`:** every commit writes an ordered JSON file (`00000000000000000000.json`, `...001.json`, …) containing *actions* (`add file`, `remove file`, `metaData`, `commitInfo`). To avoid replaying thousands of JSONs, Delta writes a **Parquet checkpoint every ~10 commits** that snapshots the current file set; readers load the latest checkpoint + any JSONs after it.

**Atomic commit / OCC:** a writer reads the latest version *N*, does its work, then attempts to create `N+1.json`. The filesystem/commit service guarantees only one writer wins that name; the loser re-reads *N+1* and retries. (On S3, Databricks uses a commit service / DynamoDB-based mutual exclusion because S3 lacks atomic put-if-absent.)

**Key features:**
- **MERGE / UPDATE / DELETE** — full row-level DML; the basis for CDC and SCD-2.
- **Time travel** — `SELECT ... VERSION AS OF 12` or `TIMESTAMP AS OF '2026-06-01'`; `DESCRIBE HISTORY` shows the commit log.
- **OPTIMIZE** — bin-packs small files into ~1 GB files; **`ZORDER BY (col1, col2)`** multi-dimensionally clusters within them.
- **Liquid clustering** — `CLUSTER BY` (Databricks) replaces partitioning + Z-Order with adaptive, incremental clustering (see §8).
- **Deletion vectors** — DELETE/MERGE/UPDATE can mark rows removed via a side file instead of rewriting the whole Parquet file (merge-on-read deletes), then materialize on next OPTIMIZE.
- **Schema evolution** — `mergeSchema` on write for additive changes; `overwriteSchema` for breaking ones; schema enforcement rejects mismatches by default.
- **VACUUM** — deletes files unreferenced for longer than the retention window (default **7 days**); time travel beyond that breaks once vacuumed.

> **In interviews:** "On Databricks I default to Delta — best Spark integration, MERGE for upserts, OPTIMIZE + Z-Order or liquid clustering for layout, deletion vectors so deletes don't rewrite whole files. The catch is it's most fully-featured *inside* the Databricks runtime; liquid clustering and some optimizations aren't in OSS Delta."

---

### 4. Apache Iceberg

Origin: Netflix. The vendor-neutral favorite — first-class support across Spark, Flink, Trino, Presto, Snowflake, BigQuery, Dremio.

**Metadata — a tree of immutable files:**

```
metadata.json          current schema, partition spec(s), snapshot list, pointer to current snapshot
   └─ manifest list     (one per snapshot) lists manifest files + partition-range stats
        └─ manifest      lists data files + per-file column stats (min/max, null counts)
             └─ data     Parquet/ORC/Avro
```

Each snapshot is immutable; a commit writes new metadata and atomically swaps the current-snapshot pointer (via a catalog — Hive Metastore, AWS Glue, Nessie, REST catalog — that provides the atomic compare-and-swap).

**Signature features:**
- **Hidden partitioning** — you partition by a *transform* (`days(event_ts)`, `bucket(16, user_id)`, `truncate(10, name)`). The partition values are derived and stored in metadata; **queries filter on the raw column** (`WHERE event_ts > ...`) and Iceberg prunes automatically. No more `WHERE dt='...'` boilerplate, and no wrong-partition-column bugs.
- **Partition evolution** — change the partition spec (e.g. `days` → `hours`) **without rewriting existing data**; old data keeps its old spec, new data uses the new one. Unique to Iceberg; impossible with directory-based Hive/Delta partitioning.
- **Schema evolution by field ID** — columns tracked by ID, not name/position, so add/drop/rename/reorder are all safe with no data rewrite.
- **Snapshot time travel** — `VERSION AS OF <snapshot-id>` or `TIMESTAMP AS OF`; expire old snapshots to reclaim space.
- **Branching & tagging** — git-like branches/tags enable **Write-Audit-Publish**: write to a branch, run DQ checks, then atomically fast-forward `main`.
- **COW or MOR per operation** — delete/update can rewrite files (COW) or write **position/equality delete files** merged at read (MOR).

> **In interviews:** "I pick Iceberg when the table must be read by many engines, or when partition strategy will change over time — hidden partitioning plus partition evolution means I'm not locked into the layout I chose on day one. It's becoming the de-facto open standard precisely because no single vendor controls it."

> 🧪 **Hands-on (cheap):** `hands_on/aws_iceberg/` runs this for real on **Athena + Glue Catalog + S3** — hidden partitioning, MERGE, time travel, schema evolution, OPTIMIZE/VACUUM in serverless SQL for pennies. A real Glue catalog (not the local filesystem catalog) is the production-correct way and shows the atomic-commit point in Q9.

---

### 5. Apache Hudi

Origin: Uber, built for high-throughput **streaming upserts and incremental processing** (CDC into the lake).

**Metadata — the timeline + a record index:**
- The **timeline** is an ordered set of *instants* (`commit`, `deltacommit`, `compaction`, `clean`, `rollback`), each atomic, giving snapshot isolation and time travel.
- A **record-level index** (bloom filter, simple, bucket, or HBase-backed) maps record keys → the file group that holds them. This is Hudi's differentiator: an upsert can find the existing record's file fast instead of scanning, making **key-based upserts cheap** at scale.

**Storage types:**
- **Copy-on-Write (COW):** updates rewrite the affected Parquet file group. Fast reads, higher write cost. Default; good for batch/read-heavy.
- **Merge-on-Read (MOR):** updates append to row-based (Avro) **log files** alongside the base Parquet; a background/scheduled **compaction** merges them. Low write latency, ideal for streaming ingestion; reads merge base + logs.

**Query types:** *snapshot* (latest merged view), *read-optimized* (base files only — faster, slightly stale on MOR), and *incremental* (only records changed since a commit — powerful for downstream incremental pipelines).

> **In interviews:** "Hudi's niche is streaming CDC with frequent upserts — its record-level index makes key upserts cheap, and incremental queries let downstream jobs pull only what changed. If the workload is mostly append/analytics, Delta or Iceberg are simpler; Hudi earns its complexity when you're upserting a firehose of changes."

> 🧪 **Hands-on (cheap):** `hands_on/aws_hudi/` writes COW + MOR tables via a **Glue (PySpark) job** to S3 + Glue Catalog, then reads them in Athena (`trips_mor_ro` vs `trips_mor_rt` makes the COW/MOR trade-off visible). Athena can read Hudi but not write it, so the write path is Spark — ~$0.02–0.05 per Glue run.

---

### 6. Copy-on-Write vs Merge-on-Read

The single most important cross-format axis (Hudi names it explicitly; Iceberg has it per-operation; Delta's deletion vectors are a MOR-style delete).

| | **Copy-on-Write (COW)** | **Merge-on-Read (MOR)** |
|---|---|---|
| On update | Rewrite the whole data file with the change applied | Write a small delta/delete file; leave base file untouched |
| Write cost | High (write amplification) | Low (append-only) |
| Read cost | Low (just read Parquet) | Higher — merge base + deltas at read time |
| Freshness | Data visible after file rewrite | Data visible immediately, no rewrite |
| Needs | — | Periodic **compaction** to keep reads fast |
| Best for | Read-heavy, batch, BI tables | Write/update-heavy, streaming CDC, low-latency ingest |

**The trade-off in one line:** COW pays at write time so reads are cheap; MOR pays at read time so writes are cheap — and you amortize the read cost back down with compaction.

---

### 7. Schema & Partition Evolution

**Schema evolution** — add/drop/rename/reorder columns over time:
- **Delta:** additive evolution via `mergeSchema`; rename/drop need `overwriteSchema` or column mapping mode. Enforced by default (rejects mismatched writes).
- **Iceberg:** safest — columns tracked by **field ID**, so rename/reorder/add/drop never corrupt old data and never rewrite it.
- **Hudi:** supported (Avro-schema based), additive-friendly; stricter than Iceberg on some changes.

**Partition evolution** — change *how* the table is partitioned:
- **Iceberg:** first-class — alter the partition spec, old data keeps its spec, no rewrite. The headline feature.
- **Delta / Hive:** not supported in the directory sense — changing partition columns means rewriting the table. (Liquid clustering sidesteps this by not using directory partitioning at all.)

> **In interviews:** The crisp contrast — "Iceberg evolves *partitioning* without a rewrite; Delta's answer to 'I chose the wrong partition column' is liquid clustering, which avoids rigid partitions entirely rather than evolving them."

---

### 8. Physical Layout: Partitioning, Bucketing, Z-Order, Liquid Clustering

How data is physically organized so queries scan less. Ordered roughly from oldest to newest technique:

| Technique | What it does | Wins when | Watch out |
|---|---|---|---|
| **Partitioning** | Splits files into directories by a column (usually low-cardinality, e.g. `dt`) | Queries filter on the partition column; time-range scans | Over-partitioning → small files; high-cardinality keys → directory explosion; skew |
| **Bucketing** | Hashes a key into a fixed number of buckets/files | Repeated joins/aggregations on a **high-cardinality** key — pre-shuffled, so joins skip the exchange | Fixed bucket count is hard to change; must match on both sides of a join |
| **Z-Order** (Delta `OPTIMIZE ZORDER BY`) | Reorders rows *within* files along a space-filling curve so multiple columns are co-located | Filters on **several** columns (not just the partition col) | A periodic rewrite (OPTIMIZE); effectiveness drops past ~3-4 columns |
| **Liquid clustering** (Databricks Delta `CLUSTER BY`) | Adaptive, **incremental** clustering on chosen keys; no directory partitioning | You want partition-like skipping without rigid dirs, the keys/skew change over time, or partitions would be too small | Databricks runtime only (not OSS Delta); can't combine with partitioning on the same table |
| **Hidden partitioning** (Iceberg) | Partition by a transform, queryable on the raw column, **evolvable** | You want partition pruning without boilerplate and the freedom to change the spec later | Iceberg-only |

**The senior framing:** partitioning is the blunt first tool (great for date-range time series); bucketing targets join shuffles; **Z-Order and liquid clustering are about multi-dimensional skipping** when queries filter on several columns. Liquid clustering is the modern default on Databricks because it fixes partitioning's two chronic failures — small files from over-partitioning and the inability to change the layout — by being incremental and key-agnostic.

> See the runnable mechanics in [07 Spark Internals](07_spark_internals.md) notebooks `13_partition_pruning_bucketing` (partition pruning + bucketed shuffle-free joins) and `15_small_files_and_filesize`.

---

### 9. Small Files & Compaction

Streaming and frequent micro-batch writes produce many small files; MOR produces delta/log files. Both kill read performance (planning + open cost — see [07](07_spark_internals.md)). Each format has a compaction story:

- **Delta:** `OPTIMIZE table [ZORDER BY (...)]` bin-packs small files into ~1 GB files and optionally clusters; `VACUUM` then removes the now-unreferenced small files after the retention window. Auto Optimize / auto compaction can do this inline on Databricks.
- **Iceberg:** `rewrite_data_files` (and `rewrite_manifests`) compaction procedures; `expire_snapshots` reclaims space; `remove_orphan_files` cleans untracked files.
- **Hudi:** **compaction** merges MOR log files into base Parquet (inline or async); `clean` removes old file versions; clustering reorganizes for locality.

> **In interviews:** "Streaming into a lakehouse always creates a small-files problem — so I schedule compaction (OPTIMIZE / rewrite_data_files / Hudi compaction) and a retention/expiry job. Without it, query planning and read time degrade even though the data is correct."

---

### 10. Decision Matrix — Delta vs Iceberg vs Hudi

| | **Delta Lake** | **Apache Iceberg** | **Apache Hudi** |
|---|---|---|---|
| Origin / governance | Databricks (LF) | Netflix (Apache) — vendor-neutral | Uber (Apache) |
| Best engine fit | Spark / Databricks | Multi-engine (Spark, Flink, Trino, Snowflake, BigQuery) | Spark / Flink |
| Upserts (MERGE) | Strong | Strong | **Strongest** (record-level index) |
| Partition evolution | No (use liquid clustering) | **Yes** | Limited |
| Hidden partitioning | No | **Yes** | No |
| Clustering | Z-Order / **liquid clustering** | sort order / Z-order via rewrite | clustering |
| Streaming CDC ingest | Good | Good | **Best** (MOR + incremental queries) |
| Multi-engine openness | Improving (UniForm exposes Iceberg/Hudi metadata) | **Best** | Moderate |
| Pick it when… | You're on Databricks/Spark; BI + ML; want simplest ops | You need engine neutrality or evolving partitioning | You're upserting a CDC firehose and need incremental pulls |

**The 30-second answer:** *Delta if you live in Spark/Databricks; Iceberg if you need a vendor-neutral table many engines read and a layout that can evolve; Hudi if your workload is heavy streaming upserts with incremental downstream consumption.* They're converging — Delta UniForm can expose a Delta table as Iceberg/Hudi metadata — so increasingly the choice is about ecosystem and write pattern, not raw capability.

---

## Scenarios

### Scenario 1: Choosing a Format for a New Lakehouse

A team is building a lakehouse on S3 for analytics + ML feature serving. Walk the decision.

- **Workload shape:** mostly append (clickstream) + daily SCD-2 upserts on dimensions → MERGE matters, but it's not a CDC firehose → Delta or Iceberg, not Hudi
- **Engines:** if it's Databricks/Spark-only → **Delta** (best integration, liquid clustering, deletion vectors). If Trino/Snowflake/Flink also read it → **Iceberg** (engine neutrality)
- **Layout:** time-series clickstream → partition by `event_date`; multi-column dashboard filters → Z-Order (Delta) or sort order (Iceberg); on Databricks prefer **liquid clustering** over partition+Z-Order
- **Layout risk:** if the partition strategy is uncertain or will change → Iceberg partition evolution, or Delta liquid clustering (both avoid a future rewrite)
- **Ops:** schedule OPTIMIZE/compaction + VACUUM/expire_snapshots; without it streaming writes degrade reads
- **Governance:** Iceberg branching enables Write-Audit-Publish — stage, validate with DQ checks ([17 §11](17_de_system_design_framework.md#11-step-5--data-quality--observability)), then publish

### Scenario 2: Fixing a Raw Parquet Table with Concurrent-Write Corruption

A nightly Spark job and an ad-hoc backfill both write the same `INSERT OVERWRITE` partitions of a plain-Parquet table; occasionally rows vanish.

- **Root cause:** no ACID on raw Parquet — overlapping writes to the same partition clobber each other; a mid-job failure leaves a half-written partition ([17 §10](17_de_system_design_framework.md#10-step-4--storage--file-format))
- **Fix:** convert to **Delta** (`CONVERT TO DELTA`) or Iceberg — atomic commits + OCC mean the second writer fails-and-retries instead of corrupting; readers always see a consistent snapshot
- **Backfill safety:** replace blind overwrite with **MERGE** (idempotent on key) or partition-scoped `replaceWhere`; reruns are now safe ([01 §4 idempotency](01_data_engineering.md#4-idempotency))
- **Layout:** OPTIMIZE + ZORDER (or liquid clustering) to fix any small-files left behind; VACUUM old files
- **Audit:** `DESCRIBE HISTORY` now gives a full commit log — who wrote what, when, and the ability to time-travel to before the bad run

### Scenario 3: Daily Dedup of a Huge Partitioned Table Without a Full Scan

A large S3 table is partitioned by day. Each day one batch arrives; you dedup on a natural key keeping the latest record. The naive job rescans the entire table every day — it must get cheaper. Three approaches, from anti-pattern to managed:

**A — Full-scan `ROW_NUMBER` (the anti-pattern).** Union all of history + the batch, rank over the whole table, overwrite.

```sql
-- ANTI-PATTERN: cost grows with TOTAL table size, every single day
WITH unioned AS (
  SELECT * FROM dedup_table               -- entire history, re-read daily
  UNION ALL SELECT * FROM incoming_batch
), ranked AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY natural_key ORDER BY event_ts DESC) rn FROM unioned
)
SELECT * FROM ranked WHERE rn = 1;         -- overwrite whole table
```
Day 400 costs ~400× day 1. The work scales with the table, not the daily volume.

**B — Partition-pruned `ROW_NUMBER` + MERGE (plain Delta/Iceberg — no special format needed).** Key insight: only the partitions the batch *touches* can contain duplicates. Split the batch into **pure inserts** (append as-is) and **updates** (dedup only against the affected partitions), and make the `MERGE` predicate include the **partition column** so the engine prunes files.

```sql
MERGE INTO dedup_table t
USING (
  SELECT * FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY natural_key ORDER BY event_ts DESC) rn
    FROM incoming_batch
  ) WHERE rn = 1
) s
ON  t.natural_key = s.natural_key
AND t.dt IN (SELECT DISTINCT dt FROM incoming_batch)   -- ← the prune: only scan touched partitions
WHEN MATCHED AND s.event_ts > t.event_ts THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```
Cost scales with **affected partitions + batch**, not the whole table. **Correctness caveat:** valid only if a key's duplicates are confined to the partitions you scan. Intraday dupes land in *today's* partition (fine). **Previous-date dupes** (a late record for an old day) land in an old partition — you must add those partitions to the `IN (...)` list, or they won't be deduped. In production you usually get both, so the pruned set = `distinct dt in batch` (covers late data automatically, since the prune is derived from the batch itself).

**C — Let the table format own upserts (Hudi record index + scheduled compaction).** Instead of computing partitions yourself, Hudi's **record-level index** maps `key → file group`, so an upsert locates the exact files to touch — no manual partition math, no partition scan. MOR writes the change as a delta log (fast write, no rewrite); a **scheduled compaction job** merges logs into base Parquet so reads stay fast.

```python
(incoming_batch.write.format("hudi")
  .option("hoodie.datasource.write.recordkey.field", "natural_key")
  .option("hoodie.datasource.write.precombine.field", "event_ts")   # keep latest on collision
  .option("hoodie.datasource.write.operation", "upsert")
  .option("hoodie.table.type", "MERGE_ON_READ")
  .mode("append").save(path))
# + async/scheduled compaction merges MOR log files → base parquet
```
Dedup becomes a property of the **write path**, not a query you author. Cost ≈ batch size (index lookup + log write) + a background compaction bill.

**The "no magic" point — conservation of work.** None of these delete the dedup cost; they *relocate* it:

| Approach | Where the cost lives | Scales with |
|---|---|---|
| A — full scan | read + full rewrite, every run | **total table size** |
| B — pruned MERGE | read of touched partitions (you did the pruning by hand) | **affected partitions + batch** |
| C — Hudi MOR | write-time index lookup + **background compaction** | **batch size** (+ async compaction) |

This is the general answer to *"how do open table formats make it faster — isn't that magic?"* → **They move the cost, usually to write-time indexing and an asynchronous compaction/OPTIMIZE job.** That's exactly why "MOR is cheap to write" *always* ships with "you must schedule compaction" ([§6](#6-copy-on-write-vs-merge-on-read), [§9](#9-small-files--compaction)). The fast query is paid for somewhere else.

---

## Sample Interview Questions

### Q1. Why use Delta/Iceberg/Hudi instead of plain Parquet on S3?

Plain Parquet is a directory of files with no coordinator — no ACID (concurrent writers corrupt each other, failed jobs leave half-written partitions), no atomic UPDATE/DELETE/MERGE, no safe schema evolution, no time travel, and expensive file listing at plan time. Open table formats add a **metadata/transaction-log layer** over the same Parquet files that tracks which files are live at each version and commits atomically. That single addition buys ACID via optimistic concurrency, row-level DML, time travel, schema/partition evolution, and data skipping from column stats in the metadata. The data files are unchanged — all the intelligence is in the metadata.

### Q2. Explain Copy-on-Write vs Merge-on-Read and when you'd choose each.

COW rewrites the entire data file when any row in it changes — so writes are expensive (write amplification) but reads are cheap (just read Parquet). MOR writes the change to a small delta/log file and leaves the base file alone — so writes are cheap and low-latency, but reads must merge base + deltas, which is slower until a **compaction** merges them down. Choose COW for read-heavy/batch/BI tables where data changes infrequently. Choose MOR for write- or update-heavy workloads — streaming CDC ingestion, frequent upserts — where you can't afford to rewrite files on every change, and you run compaction to claw the read cost back. Hudi makes this an explicit table type; Iceberg offers it per delete/update; Delta's deletion vectors are a MOR-style delete.

### Q3. When would you pick Iceberg over Delta, and vice versa?

Pick **Iceberg** when the table must be read by multiple engines (Trino, Flink, Snowflake, BigQuery, Spark) — it's vendor-neutral and the de-facto open standard — or when the partition strategy will change over time, because **hidden partitioning + partition evolution** let you change the layout without rewriting data. Pick **Delta** when you're Spark/Databricks-centric: best Spark integration, MERGE, OPTIMIZE + Z-Order, liquid clustering, and deletion vectors, with the simplest operations on that platform. The capability gap is narrowing — Delta UniForm can expose a Delta table as Iceberg metadata — so in practice the deciding factors are engine ecosystem and whether you need evolving partitioning, not a feature checklist.

### Q4. What is Iceberg hidden partitioning and why does it matter?

In Hive/Delta partitioning you create physical directories per partition value and queries must filter on the partition column (`WHERE dt='2026-06-01'`) — forget it and you full-scan; choose the wrong column and you're stuck. Iceberg instead partitions by a **transform** (`days(event_ts)`, `bucket(16, user_id)`) recorded in metadata. You query the **raw** column (`WHERE event_ts > ...`) and Iceberg derives the partition and prunes automatically — no boilerplate, no wrong-column bugs. Crucially, because the partitioning lives in metadata rather than directory structure, you can **evolve the spec** (e.g. daily → hourly) without rewriting existing data: old files keep their old spec, new files use the new one. That's something directory-based partitioning fundamentally cannot do.

### Q5. Compare Z-Order and liquid clustering.

Both improve **multi-dimensional data skipping** — co-locating rows so queries that filter on several columns read fewer files. **Z-Order** (Delta `OPTIMIZE ... ZORDER BY`) reorders rows within files along a space-filling curve; it's a periodic batch rewrite, you re-run it as data grows, and its benefit fades past ~3-4 columns. **Liquid clustering** (Databricks `CLUSTER BY`) is adaptive and **incremental** — new data is clustered as it's written without a full rewrite, it tolerates skew, and you can change the clustering keys without rewriting history. Liquid clustering also replaces directory partitioning entirely, which fixes partitioning's two chronic problems: small files from over-partitioning and the inability to change the layout. On Databricks I default to liquid clustering; Z-Order is the OSS-Delta option when liquid clustering isn't available.

### Q6. How does time travel work, and what breaks it?

Each commit produces a new immutable **version/snapshot** referencing a specific set of data files; old versions remain valid because their files still exist. So querying `VERSION AS OF n` (or a snapshot-id / timestamp) just reads the file set that version's metadata points to. What breaks it is **cleanup**: Delta `VACUUM` physically deletes files unreferenced beyond the retention window (default 7 days), and Iceberg `expire_snapshots` / Hudi `clean` do the same. Once the underlying files are gone, time travel to versions that needed them fails. So retention is a trade-off — longer retention means more storage cost but a longer time-travel/rollback window. I set it based on how far back audits or rollbacks realistically need to reach.

### Q7. A user requests GDPR deletion of their records from a 50 TB Delta table. How do you do it efficiently and ensure it's actually gone?

Run a `DELETE FROM table WHERE user_id = ...` (or MERGE) — with **deletion vectors** enabled this marks the rows deleted via a side file instead of rewriting every affected Parquet file, so the operation is cheap. But the rows still physically exist in old files referenced by history, so for true erasure I then `OPTIMIZE` to rewrite the affected files without the deleted rows and `VACUUM` with a retention low enough to purge the old files (being careful that this also truncates time travel before that point). I'd also confirm no other copies hold the data — downstream tables, backups, and any Bronze raw layer need the same deletion. GDPR erasure is a pipeline-wide concern, not a single table DELETE.

### Q8. Why does streaming into a lakehouse create a small-files problem, and how do you manage it?

A streaming or frequent micro-batch job commits on every trigger interval, and each commit writes at least one file per partition per task — so you accumulate thousands of small files quickly; MOR tables additionally accumulate delta/log files. Small files hurt reads because query planning must list and open each one, and per-file open cost dominates over actual I/O (see Spark `15_small_files`). The fix is scheduled **compaction**: Delta `OPTIMIZE` (or auto-compaction), Iceberg `rewrite_data_files`, Hudi compaction — to bin-pack into ~128 MB–1 GB files — paired with a **retention/expiry** job (VACUUM / expire_snapshots / clean) to remove the superseded small files. I treat compaction + expiry as a standing operational job for any streaming table, not an afterthought.

### Q9. How do these formats give ACID on object storage that lacks atomic operations?

Atomicity reduces to making exactly one writer's commit "win" a version number. Where the storage layer offers atomic put-if-absent (or via a catalog with compare-and-swap — Hive Metastore, Glue, Nessie, REST catalog for Iceberg), the first writer to create version `N+1` wins; concurrent writers detect the conflict, re-read the new state, and **retry** (optimistic concurrency). On S3, which historically lacked atomic put-if-absent, Delta uses a commit/coordination service (e.g. DynamoDB-based mutual exclusion) to arbitrate the commit. Isolation comes from readers pinning a snapshot — they read a fixed file set and never observe an in-progress commit. Durability is the object store's. So ACID is implemented in the metadata/commit protocol, not the file writes themselves.

### Q10. Your team standardized on Delta but a new consumer uses Trino/Flink and wants Iceberg. What are the options?

Three paths. (1) **Delta UniForm** — write Delta but have it generate Iceberg (and Hudi) metadata alongside, so the same data files are readable as an Iceberg table by Trino/Flink without copying data; lowest friction if you want to stay on Delta. (2) **Migrate to Iceberg** — if engine-neutrality is now a first-class requirement, converting to Iceberg makes it the native format for all engines and unlocks partition evolution; higher one-time cost. (3) **Dual-write / a serving copy** — generally the worst option (storage + consistency overhead) unless the consumer needs a different layout anyway. I'd default to UniForm to avoid a migration, and only move fully to Iceberg if multi-engine becomes the primary access pattern rather than a one-off.
