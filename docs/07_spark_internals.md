# 07 — Spark Internals (Hands-On)

**How to use this doc:** Read a concept, run the matching script in `hands_on/spark/`, then stare at the Spark UI tab it tells you to open. Do this for each topic. Budget 4–5 hrs for the full pass.

---

> ### THE FIRST PRINCIPLE — the one idea behind Spark, MPP, and "scale"
> In distributed data systems, **computation is cheap and embarrassingly parallel; communication — moving data between nodes — is the bottleneck and the cost.** Every performance lever in this doc is ultimately about *moving less data across the network.*
>
> - **Map-side work is free-ish:** `filter`, `map`, `select`, projection/predicate pushdown run per-partition with zero coordination — throw more machines at it and it scales linearly.
> - **Reduce-side work is where you pay:** anything that must bring *related rows together* across nodes — **shuffle** (join, `groupBy`, distinct, window, sort). That's the network, and it's the cost.
>
> **The same problem shows up in three places that look unrelated:**
> 1. **"1M HTTP requests/sec"** scales trivially because requests are *independent* (stateless / shared-nothing) — just add machines. No coordination → no bottleneck.
> 2. **Spark** — running `map`/`filter` over 10 TB is easy; the hard part is the **shuffle** a join or `groupBy` triggers, moving data across executors. That's *why* you tune shuffle partitions, **broadcast** small tables (avoid the shuffle), **bucket** (pre-shuffle once), and lean on AQE for skew.
> 3. **Redshift / MPP** — scans and filters parallelize across slices for free; the cost is **join redistribution** when two tables have different DISTKEYs and rows must move across nodes to co-locate. DISTKEY/SORTKEY exist purely to *avoid that movement*.
>
> **The unifying lever: co-locate data that's processed together so you don't have to move it.** Spark partitioning/bucketing = Redshift DISTKEY = a distributed DB's shard key = the same idea wearing different names. → cross-refs: [Topic 16 Shuffle Deep](#18-topic-16--shuffle-deep-what-physically-happens), [14 Redshift redistribution](14_aws_refresher.md#redshift), [17 DE System Design](17_de_system_design_framework.md).
>
> **Interview line:** *"Compute is the easy part of a distributed system — coordination and data movement are the hard part. So I optimize by minimizing shuffle: filter early, broadcast or bucket to skip the exchange, and pick partition/distribution keys that keep joined data on the same node."*

---

### Table of Contents

1. [Keywords — Quick Reference](#1-keywords--quick-reference)
2. [Setup](#2-setup)
3. [Topic 01 — Catalyst & `explain(extended=True)`](#3-topic-01--catalyst--explainextendedtrue)
4. [Topic 02 — DAG / Stages / Tasks](#4-topic-02--dag--stages--tasks)
5. [Topic 03 — Narrow vs Wide Transformations + Shuffle](#5-topic-03--narrow-vs-wide-transformations--shuffle)
6. [Topic 04 — `repartition` vs `coalesce`](#6-topic-04--repartition-vs-coalesce)
7. [Topic 05 — Data Skew + AQE Skew-Join Fix](#7-topic-05--data-skew--aqe-skew-join-fix)
8. [Topic 06 — Adaptive Query Execution (AQE)](#8-topic-06--adaptive-query-execution-aqe)
9. [Topic 07 — Broadcast vs Sort-Merge Join](#9-topic-07--broadcast-vs-sort-merge-join)
10. [Topic 08 — Caching / Persist + Storage Levels](#10-topic-08--caching--persist--storage-levels)
11. [Topic 09 — Tungsten + Whole-Stage Codegen](#11-topic-09--tungsten--whole-stage-codegen)
12. [Topic 10 — Executor Memory Model](#12-topic-10--executor-memory-model)
13. [Topic 11 — Parquet Predicate & Projection Pushdown](#13-topic-11--parquet-predicate--projection-pushdown)
14. [Topic 12 — Execution Model: Driver / Executors / Cluster Manager](#14-topic-12--execution-model-driver--executors--cluster-manager)
15. [Topic 13 — RDD vs DataFrame vs Dataset](#15-topic-13--rdd-vs-dataframe-vs-dataset)
16. [Topic 14 — Join Strategies — The Full Set](#16-topic-14--join-strategies--the-full-set)
17. [Topic 15 — Partitioning Deep: Pruning, Bucketing, Small Files](#17-topic-15--partitioning-deep-pruning-bucketing-small-files)
18. [Topic 16 — Shuffle Deep: What Physically Happens](#18-topic-16--shuffle-deep-what-physically-happens)
19. [Topic 17 — Memory Management Deep: Unified Model + OOM Causes](#19-topic-17--memory-management-deep-unified-model--oom-causes)
20. [Topic 18 — UDFs: Python vs Pandas/Arrow vs Built-ins](#20-topic-18--udfs-python-vs-pandasarrow-vs-built-ins)
21. [Topic 19 — File Formats: Parquet / ORC / Avro + Delta / Iceberg / Hudi](#21-topic-19--file-formats-parquet--orc--avro--delta--iceberg--hudi)
22. [Topic 20 — Dynamic Allocation & Executor Sizing on EMR](#22-topic-20--dynamic-allocation--executor-sizing-on-emr)
23. [Topic 21 — Structured Streaming (Interview Coverage)](#23-topic-21--structured-streaming-interview-coverage)
24. [Performance Tuning Checklist](#24-performance-tuning-checklist)
25. [Common Errors → Fixes Table](#25-common-errors--fixes-table)
26. [Scenario: Slow Pipeline Diagnosis](#26-scenario-slow-pipeline-diagnosis)
27. [Interview Tips Cheatsheet](#27-interview-tips-cheatsheet)
28. [Q&A — Deep Dives](#28-qa--deep-dives)

---

## 1. Keywords — Quick Reference

| Term | One-line definition |
|---|---|
| **Catalyst** | Spark's query optimizer; turns your DataFrame/SQL into an optimized physical plan via 4 plan stages |
| **Parsed plan** | Raw AST — no validation; just checks syntax |
| **Analyzed plan** | Types resolved against the catalog (column names checked) |
| **Optimized plan** | Rule-based rewrites applied (filter pushdown, constant folding, predicate pushdown) |
| **Physical plan** | Actual execution strategy — which join algorithm, which scan, SparkPlan nodes |
| **DAG** | Directed Acyclic Graph of RDD/DataFrame operations; Spark builds it lazily |
| **Job** | Triggered by an action (`.count()`, `.write()`); one job = one DAG |
| **Stage** | A set of tasks that can run without a shuffle; stage boundary = wide dependency |
| **Task** | The unit that runs on one partition on one executor core |
| **Narrow dependency** | Each input partition feeds exactly one output partition — no shuffle (e.g., `filter`, `map`) |
| **Wide dependency** | Multiple input partitions contribute to one output partition — triggers shuffle (e.g., `groupBy`, `join`) |
| **Shuffle** | Network transfer of data across executors when wide dependencies occur; writes shuffle files to disk |
| **Exchange** | The physical plan node that represents a shuffle |
| **repartition(N)** | Wide transformation — full shuffle, produces exactly N equally-sized partitions |
| **coalesce(N)** | Narrow transformation — merges partitions locally, no full shuffle; can produce skew |
| **spark.sql.shuffle.partitions** | Controls output partition count after every shuffle; **default 200** |
| **AQE** | Adaptive Query Execution; re-optimizes the plan at runtime after each shuffle stage completes |
| **Skew** | One partition has far more data than others; that task takes much longer → whole stage waits |
| **Salting** | Manually randomizing a join key to spread skewed data across more partitions |
| **autoBroadcastJoinThreshold** | Max table size (bytes) for automatic broadcast join; **default 10 MB** (10485760 bytes) |
| **BroadcastHashJoin** | Small table copied to every executor — no shuffle; fast |
| **SortMergeJoin** | Both sides sorted and merged; used when both tables exceed broadcast threshold |
| **Storage level** | Enum controlling where cached data lives: MEMORY_ONLY, MEMORY_AND_DISK, DISK_ONLY, _2 variants |
| **Tungsten** | Spark's binary memory format + code generator; stores objects off-heap in row format |
| **WholeStageCodegen** | Fuses multiple plan operators into one compiled Java function; eliminates virtual dispatch overhead |
| **Execution memory** | JVM heap region for shuffle buffers, sort buffers, aggregation hash maps |
| **Storage memory** | JVM heap region for cached RDD/DataFrame blocks |
| **spark.memory.fraction** | Fraction of JVM heap for both execution + storage together; **default 0.6** |
| **spark.memory.storageFraction** | Fraction of the above reserved for storage (protects cache from eviction); **default 0.5** |
| **spark.executor.memoryOverhead** | Off-heap overhead (Python, native libs, JVM overhead); default max(384 MB, 10% executor mem) |
| **Predicate pushdown** | Filter applied at the Parquet/ORC reader level — skips row groups before loading into JVM |
| **Projection pushdown** | Only the columns referenced by the query are read from Parquet — others never loaded |
| **RowGroup** | Parquet unit (~128 MB); has column statistics (min/max/null count) used for predicate pushdown |
| **Column chunk** | One column's data within a row group; projection pushdown skips unused column chunks |
| **Driver** | The JVM process that runs your `main()` / notebook; hosts SparkContext, builds the DAG, schedules tasks, collects results |
| **Executor** | JVM worker process on a cluster node; runs tasks, stores cached data |
| **Cluster manager** | Resource negotiator (YARN on EMR, Kubernetes, Standalone); allocates containers to the driver and executors |
| **Action** | Operation that triggers execution and returns a result: `count`, `collect`, `show`, `write`, `save`, `take`, `first`, `reduce`, `foreach` |
| **Transformation** | Lazy operation that returns a new DataFrame/RDD without running anything: `filter`, `select`, `groupBy`, `join`, `map`, `flatMap`, `distinct`, `sort`, `repartition`, `coalesce`, `withColumn`, `union`, `drop` |
| **RDD** | Resilient Distributed Dataset; the low-level API. No Catalyst, no Tungsten column format. Manual optimization. |
| **Dataset** | Typed JVM API (Scala/Java); gets Catalyst + Tungsten but with compile-time type safety. Not available in PySpark. |
| **BroadcastNestedLoopJoin** | Fallback join when no equi-join key; O(n×m) per partition; almost always a bug if it appears in the plan |
| **ShuffleHashJoin** | Hashes one side into a hash map partition-by-partition; requires one side to fit in memory per partition; faster than SMJ when data is small-medium |
| **CartesianJoin** | Every row × every row; only when no join condition at all; catastrophic for large tables |
| **Join hint** | SQL comment or Python hint (`broadcast`, `merge`, `shuffle_hash`, `shuffle_replicate_nl`) to override Spark's join strategy choice |
| **Partition pruning** | Skipping entire S3/HDFS directories based on the Hive partition path (e.g., `dt=2024-01-15/`) before any file is opened |
| **Bucketing** | Pre-shuffled, sorted files grouped into N fixed buckets by a hash of a column; eliminates the shuffle in joins/groupBys on that column |
| **Small files problem** | Writing many tiny Parquet/ORC files; each file = one task at read time → massive scheduling overhead; fix with coalesce/repartition before write |
| **External shuffle service** | A long-running daemon on each node that serves shuffle files even after executors die; required for dynamic allocation |
| **Spill** | When execution memory is exhausted, Spark serialises in-progress buffers to executor local disk; visible as "Spill (Memory)" and "Spill (Disk)" in Stages tab |
| **Fetch failure** | A reduce task cannot fetch shuffle data from a map task's host (executor died, shuffle file missing); triggers a stage retry |
| **Python UDF** | A `@udf`-decorated function; each row is serialised, sent to a Python worker process, result deserialised back — high per-row overhead |
| **Pandas UDF (PUDF)** | Vectorized UDF using Apache Arrow; sends whole batches to Python as pandas Series/DataFrame; 5–100x faster than row-at-a-time UDFs |
| **Arrow** | Apache in-memory columnar format; the bridge between JVM Spark and Python pandas in Pandas UDFs |
| **Delta Lake** | Open table format on Parquet with ACID transactions, time travel, schema enforcement, MERGE support; developed by Databricks |
| **Apache Iceberg** | Open table format with hidden partitioning, partition evolution, snapshot isolation; strong multi-engine support |
| **Apache Hudi** | Open table format optimised for streaming upserts; record-level index; COW vs MOR storage types |
| **Dynamic allocation** | `spark.dynamicAllocation.enabled=true`; Spark requests more executors when tasks queue up, releases idle ones; requires external shuffle service |
| **memoryOverhead** | Off-heap container memory for Python workers, JVM thread stacks, native libs; default `max(384 MB, executor_memory × 0.1)`; container killed by YARN if exceeded |
| **Micro-batch** | Default Structured Streaming execution mode; collects records for a trigger interval, then processes as a mini Spark batch job |
| **Watermark** | Maximum allowed lateness for event-time data in streaming; tells Spark when it is safe to emit and garbage-collect state |
| **Output mode** | Streaming result write semantics: `append` (new rows only), `update` (changed rows), `complete` (full result table every trigger) |
| **Checkpoint** | Persistent metadata (offsets, state) written to a durable store so a streaming query can restart from where it left off |

---

## 2. Setup

See `hands_on/spark/README.md` for full startup steps. Short version:

```bash
cd hands_on/spark
docker compose up -d
# Jupyter: http://localhost:8888  (token: spark)
# Spark UI: http://localhost:4040  (appears after first SparkSession starts)
```

Run each numbered script from a Jupyter terminal or cell:

```bash
python 01_catalyst.py
python 02_dag_stages.py
# ... and so on
```

---

## 3. Topic 01 — Catalyst & `explain(extended=True)`

### Concept

When you write `df.filter(...).groupBy(...).agg(...)`, Spark does NOT run it immediately. It builds a **logical plan** and hands it to **Catalyst**, the optimizer.

Catalyst runs 4 phases:

```
Your code
   ↓
Parsed Logical Plan      ← just AST, no catalog check
   ↓
Analyzed Logical Plan    ← column names resolved, types validated
   ↓
Optimized Logical Plan   ← rules applied: filter pushed down, constants folded
   ↓
Physical Plan            ← which algorithm to use (HashAggregate vs SortAggregate, BroadcastHashJoin vs SortMergeJoin)
```

**Key rule:** Catalyst pushes filters DOWN (closer to the scan) and pushes projections down. This means if you write `df.select("col1").filter("col1 > 5")`, Catalyst will reorder so the filter runs before the select — you don't have to manually put filters first.

### Run it

```bash
python 01_catalyst.py
```

### What to look at in the Spark UI

Open `localhost:4040` → **SQL tab**.

- Click any completed query.
- You see a graphical DAG of the physical plan.
- Look for **`Filter`** nodes sitting directly above **`FileScan`** — that is predicate pushdown visible in the physical plan.
- Look for **`HashAggregate`** appearing twice (partial agg on executor, final agg on driver).
- The `explain(extended=True)` printout in the terminal shows all 4 plan versions — cross-reference the SQL tab.

**In interviews:** "Catalyst is rule-based + cost-based. explain(extended=True) shows all four plans. I use it to confirm filters are pushed to the scan and to catch accidental cross-joins."

---

## 4. Topic 02 — DAG / Stages / Tasks

### Concept

Every **action** (`.count()`, `.write()`, `.collect()`) triggers a **Job**. Spark breaks the Job into **Stages**. A new stage starts every time there is a **wide dependency** (shuffle). Each stage has as many **Tasks** as there are partitions.

```
Job
 └── Stage 0  [narrow: filter → map]  → N tasks (N = number of partitions)
 └── Stage 1  [wide: groupBy shuffle] → 200 tasks (default shuffle.partitions)
 └── Stage 2  [narrow: after shuffle] → 200 tasks
```

The DAG is **lazy** — nothing runs until an action is called. This is why `df = spark.read.parquet(...)` returns instantly.

### Run it

```bash
python 02_dag_stages.py
```

### What to look at in the Spark UI

Open `localhost:4040` → **Jobs tab**.

- Each `.count()` or `.write()` = one row in the Jobs table.
- Click the job → you see the **Stage DAG**: boxes connected by arrows.
- Each box = one stage. Stage boundary = shuffle.
- Click a Stage → **Tasks tab**: one row per task. Look at columns: **Duration**, **Shuffle Read**, **Shuffle Write**, **GC Time**.
- A healthy stage has tasks all finishing in roughly the same time. A skewed stage has one task taking 10x longer.
- The **Event Timeline** in a Stage shows task start/end on each executor core — useful to spot stragglers.

**In interviews:** "Stage count tells you the number of wide dependencies plus one. If I see 12 stages in a pipeline I expected to have 3, I look for accidental shuffles — often a sort() nobody intended or a join on a non-distributed key."

---

## 5. Topic 03 — Narrow vs Wide Transformations + Shuffle

### Concept

**Narrow** = no data movement across partitions. Each output partition depends on at most one input partition. Examples: `filter`, `map`, `select`, `union`, `coalesce`.

**Wide** = output partition depends on multiple input partitions. Data must be shuffled across the network. Examples: `groupBy`, `join` (non-broadcast), `distinct`, `repartition`, `sort`.

```
Narrow:  P1_in → P1_out   (same machine, no network)
         P2_in → P2_out

Wide:    P1_in ─┐
         P2_in ─┤→ P1_out  (data mixed across executors = SHUFFLE)
         P3_in ─┘
```

**What shuffle costs:**

1. Map tasks write shuffle files to local disk (**shuffle write**).
2. Reduce tasks read those files over the network (**shuffle read**).
3. This involves disk I/O, serialization, and network — the most expensive operation in Spark.

You minimise shuffles by:
- Filtering early (reduce data before the shuffle).
- Broadcasting small tables instead of joining via shuffle.
- Repartitioning once at the start and not again.

### Run it

```bash
python 03_shuffle.py
```

### What to look at in the Spark UI

Open `localhost:4040` → **Stages tab**.

- A stage with **Shuffle Write > 0 bytes** is a wide stage (the stage that writes shuffle data).
- The next stage will show **Shuffle Read > 0 bytes**.
- In the physical plan (SQL tab), an **`Exchange`** node is every shuffle. Count them: each Exchange = one stage boundary.
- Look at **Shuffle Read** per task in the task table — if one task reads 500 MB and others read 2 MB, that's skew.

**In interviews:** "I count Exchange nodes in the physical plan to count shuffles. My rule: never shuffle more than you have to. Wide transformations that look harmless — like .distinct() — still shuffle. I replace .distinct() with .dropDuplicates() when possible on a specific column to reduce data before the shuffle."

---

## 6. Topic 04 — `repartition` vs `coalesce`

### Concept

Both change the number of partitions. The key difference:

| | `repartition(N)` | `coalesce(N)` |
|---|---|---|
| Type | Wide (shuffle) | Narrow (no shuffle) |
| Partition sizes | Even, balanced | Uneven (some tasks may be large) |
| Use when | You need exactly N balanced partitions | Reducing partition count before a write |
| Stage cost | Adds an Exchange node | No Exchange |
| Can increase N? | Yes | No (can only reduce) |

**`spark.sql.shuffle.partitions = 200`** (default):
This controls how many output partitions are produced after EVERY shuffle (groupBy, join, etc.). For small data this means 200 tiny tasks — waste. For large data you may need 2000+. Tune it per job:

```python
spark.conf.set("spark.sql.shuffle.partitions", "50")  # for small data
```

With AQE on, Spark can automatically coalesce these 200 partitions down at runtime (Topic 06).

### The three partition knobs — which one governs what

A constant source of confusion: **`shuffle.partitions` does *not* control how many partitions a file read produces.** There are three separate knobs, each for a different phase:

| Knob | Default | Governs | World |
|---|---|---|---|
| `spark.default.parallelism` | total cores (local: `local[N]` threads) | **RDD** ops — `sc.parallelize()`, RDD `reduceByKey`/`join` output | RDD API |
| `spark.sql.files.maxPartitionBytes` | **128 MB** | **file reads** — how a scan splits into partitions | DataFrame read |
| `spark.sql.shuffle.partitions` | **200** | **shuffles** — groupBy, join, distinct, window, agg output | DataFrame post-shuffle |

**Mental model:** *RDD ops → `default.parallelism`; DataFrame reads → `maxPartitionBytes`; DataFrame shuffles → `shuffle.partitions`.*

**File-read partition count** ≈ `ceil(totalBytes / maxSplitBytes)`, where:
```
bytesPerCore  = totalBytes / minPartitionNum         # floor; minPartitionNum defaults to default.parallelism
maxSplitBytes = min(maxPartitionBytes, max(openCostInBytes(4MB), bytesPerCore))
```
So for a **large** file, `maxPartitionBytes` (128 MB) dominates → `10 GB / 128 MB ≈ 80` read partitions. For a **small** file on a big cluster, the `minPartitionNum` floor (≈ `default.parallelism`) kicks in so you don't get 1 partition and idle cores. `default.parallelism` is really an RDD-era knob — in the DataFrame world it only matters as this read floor; smaller `maxPartitionBytes` → **more** read partitions.

⚠️ **The recurring trap:** setting `spark.sql.shuffle.partitions` and expecting a plain `spark.read.parquet(...).write(...)` to change — it won't. `shuffle.partitions` only takes effect once there's an `Exchange` (a wide op). A pure read/write has no shuffle, so it's governed entirely by `maxPartitionBytes`.

### `repartition` variants — two axes: *how many* and *how*

`repartition` isn't one thing. It varies on **partition count** and on **how rows are assigned to partitions**:

| Call | Distribution | Partition count | Shuffle | Use |
|---|---|---|---|---|
| `repartition(n)` | **round-robin** (even, value-blind) | `n` | wide | rebalance / increase parallelism |
| `repartition(col)` / `repartition(c1, c2)` | **hash** of column(s) | `spark.sql.shuffle.partitions` (200) | wide | co-locate equal keys before groupBy/join |
| `repartition(n, col)` | **hash** of column(s) | `n` (exact) | wide | co-locate keys **and** fix file/partition count |
| `repartitionByRange(n, col)` | **range** (sorted, sampled boundaries) | `n` | wide | ordered output / sorted writes; skew-friendlier than hash |
| `repartitionByRange(col)` | **range** | `shuffle.partitions` | wide | same, default count |
| `coalesce(n)` | **merge** (no redistribution) | `n` (**decrease only**) | **narrow** | shrink partitions cheaply |

**The three distribution modes:**
- **Round-robin** (`repartition(n)`) — spreads rows evenly regardless of value → balanced sizes. Pure rebalancing. Plan node: `Exchange RoundRobinPartitioning`.
- **Hash** (`repartition(col)`) — `hash(col) % numPartitions`; equal keys land together, enabling shuffle-free downstream key ops. **Skewed key → skewed partition** (Topic 05). Plan node: `Exchange hashpartitioning(col)`.
- **Range** (`repartitionByRange(col)`) — samples data to pick sorted range boundaries (partition 0 = smallest values). Good before ordered writes; handles moderate skew better than hash but is non-deterministic (sampling) and needs an orderable column. Plan node: `Exchange rangepartitioning`.

**Partition count = task count for that stage** (Topic 02): whatever number you force here is exactly how many tasks the *next* stage runs — independent of cores (cores only cap how many run concurrently) and independent of `shuffle.partitions` (an explicit `repartition(n)` **overrides** it for that shuffle). ⚠️ But this holds only until the **next** wide op: a later `groupBy`/`join` on a different key triggers a fresh shuffle that *does* use `shuffle.partitions`. So `repartition(2)` gives 2 tasks for that stage only — and forcing a tiny count starves parallelism (idle cores) and bloats each partition (spill/OOM, Topic 17).

**Not the same as writer `partitionBy`/`bucketBy`** — those are *disk layout* (Hive folders / bucket files), not in-memory repartitioning. `repartition(col)` distributes across Spark partitions in memory; `partitionBy(col)` writes `col=.../` directories for pruning. See Topic 15.

### Run it

```bash
python 04_repartition_coalesce.py
```

### What to look at in the Spark UI

Open `localhost:4040` → **SQL tab** for the two queries side by side.

- `repartition(10)` plan has an **`Exchange RoundRobinPartitioning`** node.
- `coalesce(10)` plan has **no Exchange** — just a `Coalesce` node.
- In the Stages tab: `repartition` adds a stage; `coalesce` does not.
- In the Tasks tab for the `repartition` stage: all 10 tasks should have similar data sizes (balanced). In the `coalesce` case, check task durations — some may be 3–4x longer (uneven merge).

**In interviews:** "I use coalesce before writing to S3 to reduce small files without adding a shuffle. I use repartition when I need balanced partitions before a join — so the join tasks are even. Never use repartition(1) on large data — that's a single task bottleneck."

---

## 7. Topic 05 — Data Skew + AQE Skew-Join Fix

### Concept

**Skew** means one partition has far more rows than others. This makes one task (the "straggler") take 10x–100x longer than the rest. The whole stage waits for it.

How skew appears:

```
Stage 5 — Tasks:
  Task 0:  2 MB  → 1.2 s
  Task 1:  2 MB  → 1.1 s
  Task 2:  2 MB  → 1.3 s
  Task 3: 800 MB → 47 s    ← STRAGGLER
```

**Manual fix — Salting:**

Add a random salt to the skewed key to spread it across multiple partitions:

```python
import pyspark.sql.functions as F

N = 10
# On the large/skewed table: explode the key
big_df = big_df.withColumn("salt", (F.rand() * N).cast("int"))
big_df = big_df.withColumn("salted_key", F.concat(F.col("join_key"), F.lit("_"), F.col("salt")))

# On the small table: replicate the key N times
small_df = small_df.withColumn("salt", F.explode(F.array([F.lit(i) for i in range(N)])))
small_df = small_df.withColumn("salted_key", F.concat(F.col("join_key"), F.lit("_"), F.col("salt")))

result = big_df.join(small_df, "salted_key")
```

**AQE Skew-Join fix (automatic):**
When `spark.sql.adaptive.enabled = True` (default in Spark 3.2+) and `spark.sql.adaptive.skewJoin.enabled = True` (default True), AQE detects skewed partitions after the shuffle and splits them automatically. No code change needed.

Threshold: `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes` = **256 MB** default.

### Run it

```bash
python 05_skew.py
```

### What to look at in the Spark UI

Open `localhost:4040` → **Stages tab** → click the join stage.

**Without AQE fix:**
- Tasks list: one task has Duration = 30–60s, the rest are <2s.
- That task's **Shuffle Read Size** is 10–50x larger than others.
- This is the straggler. The whole stage waited for it.

**With AQE skew-join on:**
- The Stages tab may show the straggler partition split into multiple sub-tasks (AQE creates extra tasks for skewed partitions).
- In the SQL tab, the plan shows `AQEShuffleRead` wrapping the Exchange — this is AQE at work.
- Task durations become much more even.

**In interviews:** "I diagnose skew by sorting tasks by duration in the Spark UI. If one task is 10x the median, I check its shuffle read size. For Spark 3.x I first enable AQE — it handles skew-joins automatically. If I need to handle skew before the join (at write time), I salt."

---

## 8. Topic 06 — Adaptive Query Execution (AQE)

### Concept

AQE is Spark 3's runtime re-optimizer. It waits for a shuffle stage to complete, looks at the actual data statistics, and re-optimizes the next stage. Three things it does:

1. **Coalesce shuffle partitions:** If `spark.sql.shuffle.partitions=200` but actual data only needs 5 partitions, AQE merges them. You get fewer, larger tasks instead of 200 tiny ones.

2. **Skew join handling:** Detects skewed partitions (> 256 MB or 5x median by default) and splits them into smaller sub-partitions automatically.

3. **Dynamic join strategy switching:** If Spark initially chose SortMergeJoin but after the shuffle sees one side is tiny, it can switch to BroadcastHashJoin at runtime.

**Key config:**

```python
spark.conf.set("spark.sql.adaptive.enabled", "true")           # default True in Spark 3.2+
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")  # default True
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")  # default True
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "268435456")  # 256 MB default
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5")  # 5x median, default
```

### Run it

```bash
python 06_aqe.py
```

### What to look at in the Spark UI

Open `localhost:4040` → **SQL tab**.

- Look for **`AQEShuffleRead`** nodes in the plan — this means AQE post-processed the shuffle output.
- With partition coalescing: the plan shows fewer partitions than `spark.sql.shuffle.partitions`.
- In **Stages tab**: after AQE coalescing you see fewer tasks in the post-shuffle stage (e.g., 12 tasks instead of 200).
- With dynamic join switch: the plan shows `BroadcastHashJoin` even if you expected `SortMergeJoin` — because AQE saw the smaller side fit within `autoBroadcastJoinThreshold` at runtime.

**In interviews:** "AQE is why I keep spark.sql.shuffle.partitions=200 as the default and let AQE coalesce down — rather than trying to set the 'right' number upfront. The right number changes partition by partition at runtime. AQE measures it."

---

## 9. Topic 07 — Broadcast vs Sort-Merge Join

### Concept

Spark has multiple join strategies. Two you must know:

**BroadcastHashJoin:**
- One table (the small one) is sent to every executor in full.
- The large table's partitions are then joined locally — no shuffle needed.
- Fast, no network round-trip for the large table.
- Limit: the broadcast table must fit in memory on each executor. Default threshold: **10 MB** (`autoBroadcastJoinThreshold = 10485760` bytes).

**SortMergeJoin:**
- Both tables are shuffled by the join key, sorted, then merged.
- Works for large-large joins.
- Requires two shuffles (one per table) + a sort.
- Slow, but scales to any size.

```
Broadcast:     Small table → sent to ALL executors
               Large table → each partition joined locally (no shuffle)

SortMergeJoin: Table A → shuffle by key → sort
               Table B → shuffle by key → sort
               Merge (like merge sort step)
```

**Forcing a broadcast:**

```python
from pyspark.sql.functions import broadcast
result = big_df.join(broadcast(small_df), "key")
```

**Disabling auto-broadcast (for testing SortMergeJoin):**

```python
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
```

### Run it

```bash
python 07_broadcast_join.py
```

### What to look at in the Spark UI

Open `localhost:4040` → **SQL tab**.

**BroadcastHashJoin query:**
- Plan shows `BroadcastHashJoin` node.
- Below it: `BroadcastExchange` on the small side (the broadcast).
- The large side has NO Exchange node — no shuffle.
- In Stages tab: only one stage (no shuffle stage for the large table).

**SortMergeJoin query:**
- Plan shows `SortMergeJoin`.
- Both sides have `Exchange hashpartitioning` — two shuffles.
- In Stages tab: multiple stages (shuffle + sort + merge).
- Much higher Shuffle Read/Write numbers.

**In interviews:** "autoBroadcastJoinThreshold defaults to 10 MB. For a lookup table I know is 50 MB, I use broadcast() explicitly. I don't rely on Spark's size estimate — catalog stats are often stale. One caution: if I broadcast a 2 GB table by mistake, executors OOM. I set a hard limit via the threshold and use explicit broadcast() only when I've checked the size."

---

## 10. Topic 08 — Caching / Persist + Storage Levels

### Concept

`.cache()` and `.persist()` tell Spark to keep a DataFrame in memory (or disk) after it is computed, so subsequent actions don't recompute it from scratch.

`.cache()` is shorthand for `.persist()` at the *default* storage level. The default differs by API: for **DataFrames/Datasets** it is `MEMORY_AND_DISK`; for raw **RDDs** it is `MEMORY_ONLY`. (PySpark DataFrame code gets `MEMORY_AND_DISK`.)

**Storage levels:**

| Level | Meaning |
|---|---|
| `MEMORY_ONLY` | Store as deserialized Java objects in JVM heap. Fastest access. Evicted (not spilled) if memory full. |
| `MEMORY_AND_DISK` | Deserialised in memory; spills to local disk if memory full. **Default for `.cache()`** |
| `MEMORY_ONLY_SER` | Serialised (Kryo/Java) objects in heap. Less memory but slower access. |
| `MEMORY_AND_DISK_SER` | Serialised, spills to disk. Good balance for large datasets. |
| `DISK_ONLY` | Only on executor local disk. Slowest but no heap pressure. |
| `MEMORY_ONLY_2` / `MEMORY_AND_DISK_2` | Replicated on 2 executors for fault tolerance. Doubles memory usage. |
| `OFF_HEAP` | Tungsten off-heap memory (requires `spark.memory.offHeap.enabled=true`). Avoids GC. |

**When to cache:**
- A DataFrame used in multiple actions (e.g., you `.count()` it AND `.write()` it).
- A base table used in multiple iterations of a loop.
- An expensive join result reused downstream.

**When NOT to cache:**
- DataFrames used only once.
- Very large DataFrames that exceed executor memory — they'll spill to disk and be slower than just re-computing.
- DataFrames early in the pipeline that are cheap to recompute.

**Always unpersist when done:**

```python
df.unpersist()
```

### Run it

```bash
python 08_caching.py
```

### What to look at in the Spark UI

Open `localhost:4040` → **Storage tab**.

- After `.cache()` and a triggering action, the DataFrame appears here.
- Columns: **Fraction Cached**, **Size in Memory**, **Size on Disk**.
- If Size on Disk > 0 → data spilled to disk (memory not enough).
- Click the RDD/DataFrame entry to see **per-partition** caching detail.

Also look at **Jobs tab**:
- First job that triggers the cache: you see the full computation (all stages).
- Second job that reuses the cache: you see **`(0 skipped)`** on stages that were cached — Spark skipped recomputing them.

**In interviews:** "I look at the Storage tab to confirm caching worked. If I see Fraction Cached < 1.0 or data on disk, the dataset is too large for memory — I either switch to MEMORY_AND_DISK_SER (smaller footprint) or reconsider whether caching is worth it. Always unpersist — leaked caches cause executor OOM in long-running jobs."

---

## 11. Topic 09 — Tungsten + Whole-Stage Codegen

### Concept

**Tungsten** is Spark's binary off-heap memory manager and execution engine (introduced in Spark 1.5, improved continuously). It stores data in a compact binary format rather than as JVM objects, which:
- Reduces GC pressure (objects are off-heap).
- Enables SIMD/CPU-cache-friendly memory layouts.
- Allows unsafe memory operations (sun.misc.Unsafe).

**Whole-Stage Codegen** (enabled by default since Spark 2.0) fuses multiple plan operators into a single compiled Java class. Instead of a virtual function call per row per operator:

```
Without codegen:
  Row → Filter.process() → Project.process() → Aggregate.process()   ← 3 virtual calls per row

With WholeStageCodegen:
  Row → CompiledFunction.process()   ← 1 compiled function, no virtual dispatch
```

The compiled function is generated at runtime specifically for your query's operators and types. This can be 2–10x faster for CPU-bound queries.

**Config:**

```python
spark.conf.set("spark.sql.codegen.wholeStage", "true")   # default True
spark.conf.set("spark.sql.codegen.fallback", "true")     # fall back gracefully if codegen fails
```

To see the generated code:

```python
spark.conf.set("spark.sql.codegen.comments", "true")
df.explain("codegen")  # prints the generated Java code
```

### Run it

```bash
python 09_tungsten_codegen.py
```

### What to look at in the Spark UI

Open `localhost:4040` → **SQL tab**.

- Click any query that uses aggregation or filtering.
- Look for operators wrapped in a box labeled **`WholeStageCodegen`** with a lightning bolt icon (⚡).
- Everything inside that box is fused into one compiled function.
- Operators OUTSIDE the box (e.g., `Exchange`, `Sort`, `BroadcastExchange`) cannot be codegen'd — they involve data movement.
- If you disable codegen (`spark.sql.codegen.wholeStage=false`) and re-run, the plan shows no boxes — and the query will be noticeably slower.

**In interviews:** "WholeStageCodegen is why modern Spark is 10x faster than early Spark for CPU-bound operations. The lightning bolt in the SQL tab is the visual indicator. Operators that can't be fused — Exchanges, external sorts — are outside the box. For memory-bound jobs Tungsten's binary format reduces GC, which I see in the executor GC Time column of the Stages tab."

---

## 12. Topic 10 — Executor Memory Model

### Concept

Each Spark executor is a JVM process. Its heap is divided as follows:

```
Total Executor Memory (spark.executor.memory, e.g., 4g)
├── Reserved Memory: 300 MB (hardcoded, for Spark internals)
├── Spark Memory Pool: (heap - 300 MB) × spark.memory.fraction (default 0.6)
│   ├── Storage Memory: Spark Pool × spark.memory.storageFraction (default 0.5)
│   │   └── Cached RDDs/DataFrames live here
│   └── Execution Memory: rest of Spark Pool
│       └── Sort buffers, hash tables, shuffle buffers live here
└── User Memory: (heap - 300 MB) × (1 - spark.memory.fraction)
    └── Your Python UDFs, Kryo serialiser objects, etc.
```

Storage and Execution memory share the pool. If execution needs more, it can borrow from storage (evicting cached blocks). If storage needs more, it can borrow from execution (but execution can evict storage blocks if it needs the space back).

**Off-heap / overhead memory (not part of JVM heap):**

```
spark.executor.memoryOverhead = max(384 MB, executor_memory × 0.1)
```

This covers: Python worker process memory (PySpark), native library memory, JVM overhead (thread stacks, code cache).

**Total container memory asked from the cluster:**

```
total = spark.executor.memory + spark.executor.memoryOverhead
```

**Practical defaults for a 4g executor:**

```
Reserved:   300 MB
Spark pool: (4096 - 300) × 0.6 = 2277 MB
  Storage:  2277 × 0.5 = 1138 MB
  Execution: 1138 MB
User:       (4096 - 300) × 0.4 = 1518 MB
Overhead:   max(384, 4096 × 0.1) = 409 MB
Container:  4096 + 409 = ~4.5 GB
```

### Run it

```bash
python 10_executor_memory.py
```

### What to look at in the Spark UI

Open `localhost:4040` → **Executors tab**.

- Each row = one executor (or driver).
- Columns to study:
  - **Storage Memory**: used / total — how much cache is filled.
  - **Task Time (GC Time)**: high GC Time (>10% of task time) means heap pressure — increase executor memory or reduce data per executor.
  - **Shuffle Read / Write**: total shuffle data per executor.
  - **Peak JVM Memory**: maximum heap used — compare to configured executor memory to see how close to OOM you are.
- Click on an executor to see its task history.

**In interviews:** "The memory model question is asked to separate people who tuned Spark from people who just wrote it. Key numbers: 0.6 for spark.memory.fraction, 0.5 for storageFraction, 300 MB reserved hardcoded. If I see GC time > 10% of task time in the Executors tab, the executor is heap-constrained. I either increase executor memory, reduce the number of tasks per executor, or switch cache storage level to _SER to compress the footprint."

---

## 13. Topic 11 — Parquet Predicate & Projection Pushdown

### Concept

**Parquet is a columnar format.** It stores data in:
- **Row groups** (~128 MB each by default): large horizontal chunks of rows.
- **Column chunks**: each column's data within a row group, stored separately.
- **Footer**: metadata with column statistics (min value, max value, null count) per row group.

Spark reads this metadata before reading any data.

**Predicate Pushdown:**
If your query has `WHERE event_date = '2024-01-15'`, Spark checks each row group's min/max for `event_date`. If `max < '2024-01-15'`, the entire row group is skipped — zero bytes read from that chunk. This happens at the Parquet reader level, before data enters the JVM.

**Projection Pushdown:**
If your query uses only `user_id` and `amount` from a 20-column table, only those two column chunks are read. The other 18 columns are never loaded. This reduces I/O dramatically.

**For pushdown to work well:**
- Sort/partition the data by the filter column — consecutive rows in the same group share similar values, maximising skip ratio.
- Avoid `SELECT *` — it defeats projection pushdown.
- For date-range filters, partition by date in the folder structure too (Hive partitioning) for directory-level pruning on top of row-group-level pruning.

**Config:**

```python
spark.conf.set("spark.sql.parquet.filterPushdown", "true")        # default True
spark.conf.set("spark.sql.parquet.columnarReaderBatchSize", "4096")  # rows per read batch
```

### Run it

```bash
python 11_parquet_pushdown.py
```

### What to look at in the Spark UI

Open `localhost:4040` → **SQL tab** → click the Parquet scan query.

- Find the **`FileScan parquet`** node (at the bottom of the plan — the leaf).
- Click it to expand the details tooltip or look at the plan text.
- You will see:
  - **`PushedFilters:`** — lists the filters that were pushed to the Parquet reader (e.g., `[IsNotNull(amount), GreaterThan(amount,1000.0)]`). These run in the file reader, not in Spark's JVM operators.
  - **`ReadSchema:`** — lists only the columns actually read. If your table has 20 columns and the query uses 3, only 3 appear here. That's projection pushdown.
- Compare two queries: `SELECT * WHERE amount > 1000` vs `SELECT user_id, amount WHERE amount > 1000`. The ReadSchema line will differ — proving projection pushdown is working.

**In interviews:** "I verify predicate pushdown is working by checking PushedFilters in the FileScan node. If a filter is NOT in PushedFilters, it runs in Spark (slower). Common reasons filters don't push: UDFs, type cast mismatches, or non-native Parquet predicates. I avoid UDFs on filter columns — rewrite them as native column expressions so pushdown works."

---

## 14. Topic 12 — Execution Model: Driver / Executors / Cluster Manager

### Concept

Every Spark application has three distinct processes.

**Driver** — the JVM that runs your `main()` or your notebook cell. It:
- Creates the `SparkContext` / `SparkSession`.
- Builds the logical plan and hands it to Catalyst.
- Schedules tasks onto executors via the cluster manager.
- Collects results from executors when an action needs data back (e.g., `.collect()`).
- Hosts the Spark UI on port 4040.

The driver's resources are set separately from executors:
```python
spark-submit --driver-memory 4g --driver-cores 2
```

**Executors** — one JVM process per worker slot, launched by the cluster manager:
- Run tasks assigned by the driver.
- Store cached partition data in executor memory.
- Write/read shuffle files on local disk.
- Report metrics back to the driver.

**Cluster manager** — allocates containers (driver + executors) from the cluster:
- **YARN on EMR**: `ResourceManager` + `NodeManager` on each node; Spark requests containers via an `ApplicationMaster`.
- **Kubernetes**: driver runs in a Pod; each executor is its own Pod; the k8s API server is the cluster manager.
- **Standalone**: Spark's own built-in cluster manager; simple but no resource isolation.

**Job → Stage → Task hierarchy:**

```
Action triggered (e.g., df.write())
  └── Job (one per action)
        └── Stage 0  [scan + filter, narrow]       → N tasks (N = input partitions)
        └── Stage 1  [shuffle write, wide]         → N tasks
        └── Stage 2  [shuffle read + aggregate]    → spark.sql.shuffle.partitions tasks
              └── Task  (one per partition, runs on one executor core)
```

**Lazy evaluation** — transformations build a DAG of logical operations but execute nothing. Only an action (`count`, `collect`, `write`, `save`, `show`, `take`, `first`, `reduce`, `foreach`) triggers the DAG to be submitted to the scheduler.

**Full transformation list (lazy, no execution):**
`filter`, `select`, `withColumn`, `drop`, `alias`, `cast`, `groupBy`, `agg`, `join`, `union`, `unionByName`, `distinct`, `dropDuplicates`, `sort`, `orderBy`, `repartition`, `coalesce`, `map`, `flatMap`, `mapPartitions`, `limit`, `sample`, `crossJoin`, `explode`, `pivot`, `unpivot`, `where`

**Full action list (triggers execution):**
`count`, `collect`, `show`, `take`, `first`, `head`, `reduce`, `foreach`, `foreachPartition`, `write` / `save` / `saveAsTable`, `toLocalIterator`, `toPandas`, `describe`, `summary`

### What to look at in the Spark UI

Open `localhost:4040` → **Executors tab**.

- Each row = one executor. The first row (ID=driver) is the driver process.
- Columns: **Task Time**, **GC Time**, **Shuffle Read/Write**, **Storage Memory**.
- If you see only one executor with ID "driver" and one worker, your `local[*]` session is running driver + executor in the same JVM (normal for local mode).
- In cluster mode on YARN, each executor row = a YARN container.

> **In interviews:** "The driver is the brain — it never touches data except during `.collect()`. Executors are the muscles. I keep `.collect()` off hot paths because it pulls all data to the driver JVM and can OOM it. On EMR/YARN, the driver runs in an ApplicationMaster container; its memory is separate from executor memory. On k8s, each executor is a pod, so pod eviction kills executors independently."

---

## 15. Topic 13 — RDD vs DataFrame vs Dataset

### Concept

Spark has three APIs, each with different trade-offs:

| | RDD | DataFrame | Dataset |
|---|---|---|---|
| Introduced | Spark 1.0 | Spark 1.3 | Spark 1.6 |
| Type safety | Runtime only | Runtime only | Compile-time (JVM) |
| Language | Any | Any (PySpark, Scala, Java, R) | Scala + Java only |
| Catalyst optimizer | No | **Yes** | **Yes** |
| Tungsten binary format | No | **Yes** | **Yes** |
| Schema | None | Inferred or declared | Declared (case class) |
| Best for | Low-level control, custom partitioning logic | 99% of production ETL | Typed domain objects in Scala |

**Why DataFrame/SQL gets Catalyst + Tungsten and RDD doesn't:**
- RDDs are opaque Java/Python lambdas — Spark cannot inspect what your function does or optimise across it.
- DataFrames express operations as **relational algebra** (filter, projection, join, aggregation) — Catalyst can reorder, fuse, and push down these operations because they have well-defined semantics.
- Tungsten's binary row format requires schema knowledge at the outset. RDDs carry arbitrary Java objects — GC-heavy, no SIMD layout.

**Practical rule:**
- Use **DataFrame / SQL** for all ETL, aggregation, join work.
- Use **RDD** only when you need `mapPartitions` with complex stateful logic that can't be expressed in DataFrame transformations, or when you need a custom `Partitioner`.
- **Dataset** (Scala only) when you want compile-time type safety on complex domain objects — e.g., a `Dataset[Transaction]` instead of `DataFrame`.

**Converting between them:**

```python
# DataFrame → RDD
rdd = df.rdd                          # RDD of Row objects

# RDD → DataFrame (need a schema)
from pyspark.sql import Row
rdd2 = rdd.map(lambda r: Row(id=r.id, amount=r.amount * 2))
df2 = spark.createDataFrame(rdd2)

# PySpark has no Dataset — Python is dynamically typed
```

> **In interviews:** "I always start with DataFrame/SQL. If I get a performance problem that Catalyst can't help with — like a custom repartitioning scheme that requires a Python `Partitioner` subclass — I drop to RDD for that step and come back up to DataFrame. Avoid mixing the APIs repeatedly in a single pipeline; each `.rdd` conversion breaks Tungsten's binary format and forces Java serialization."

---

## 16. Topic 14 — Join Strategies — The Full Set

### Concept

Spark picks a join strategy based on table sizes and the presence of an equi-join key. Five strategies exist:

**1. BroadcastHashJoin (BHJ)**
- One side is small enough to broadcast to every executor.
- Driver collects the small table, serialises it, and sends it to all executors.
- Each executor builds a hash map from the broadcast table in memory.
- The large table's partitions are scanned locally and probed against the hash map.
- **No shuffle** of the large table. Fastest join.
- Threshold: `spark.sql.autoBroadcastJoinThreshold` = 10 MB default.

**2. ShuffleHashJoin (SHJ)**
- Both sides shuffled by join key into matching partitions.
- The smaller side of each partition pair is loaded into a hash map in memory.
- The larger side streams through and probes the hash map.
- No sort required (unlike SMJ).
- Risk: the smaller partition must fit in executor memory — OOM if a skewed partition is large.
- Chosen when: one side is smaller than the broadcast threshold but still not broadcastable across all executors; or AQE detects a runtime size small enough.

**3. SortMergeJoin (SMJ)**
- Both sides shuffled by join key.
- Each partition pair is sorted, then merged (like merge sort's merge step).
- No per-partition size requirement — works for any size.
- Default for large-large joins.
- Costs: 2× shuffle + 2× sort.

**4. BroadcastNestedLoopJoin (BNLJ)**
- Fallback when there is **no equi-join key** (e.g., `A.start <= B.end AND A.end >= B.start`).
- One side is broadcast, then every row of the broadcast table is compared to every row of each partition of the other side → O(n × m) per partition.
- Almost always a performance disaster on large tables. If you see it in an explain plan, investigate whether a key can be added.

**5. CartesianJoin**
- Cross join: no condition at all (`df1.crossJoin(df2)`).
- Every row from left × every row from right.
- Output size = n × m rows. Use only on very small tables.

**How Spark chooses:**

```
Size of smaller table:
  < autoBroadcastJoinThreshold (10 MB)  → BroadcastHashJoin
  < spark.sql.join.preferSortMergeJoin threshold → ShuffleHashJoin (if enabled)
  else → SortMergeJoin

No equi-join key → BroadcastNestedLoopJoin (if one side small) or CartesianJoin
```

**Join hints** (override Spark's choice):

```python
# Python API hints
df1.join(df2.hint("broadcast"), "key")           # BroadcastHashJoin
df1.join(df2.hint("merge"), "key")               # SortMergeJoin
df1.join(df2.hint("shuffle_hash"), "key")        # ShuffleHashJoin
df1.join(df2.hint("shuffle_replicate_nl"), "key")# BroadcastNestedLoopJoin

# SQL hints (inside SQL string)
# SELECT /*+ BROADCAST(t2) */ * FROM t1 JOIN t2 ON t1.k = t2.k
# SELECT /*+ MERGE(t2) */ ...
```

**Skew in joins:**
When the join key has an uneven distribution (e.g., one customer_id accounts for 30% of all orders), one partition after the shuffle is enormous. AQE's skew-join feature (`spark.sql.adaptive.skewJoin.enabled=true`) splits skewed partitions automatically. For large offline skew, manual salting (Topic 05) is more predictable.

### What to look at in the Spark UI

Open `localhost:4040` → **SQL tab** → click the join query.

- The join strategy name appears on the join node: `BroadcastHashJoin`, `SortMergeJoin`, `ShuffleHashJoin`, `BroadcastNestedLoopJoin`.
- `BroadcastExchange` appears below the broadcast side — this is where the small table is collected and broadcast.
- `Exchange hashpartitioning` nodes represent the shuffle for SMJ/SHJ.
- Count Exchange nodes: BHJ has 1 (broadcast side only), SMJ has 2 (both sides).
- In Stages tab: BHJ = 1 stage. SMJ = 3 stages (shuffle A, shuffle B, merge).

> **In interviews:** "My decision tree: table < 10 MB → let Spark broadcast automatically. Table I know is < 200 MB → use `broadcast()` hint explicitly (Spark's size estimate from catalog stats is often stale after filters). Both large → SMJ, consider bucketing to eliminate the shuffle. If I see BroadcastNestedLoopJoin in prod, I treat it as a bug — someone wrote a non-equi join on a large table."

---

## 17. Topic 15 — Partitioning Deep: Pruning, Bucketing, Small Files

### Concept

**Partition pruning (Hive-style directory partitioning):**
When you write data with `partitionBy`, Spark creates a directory hierarchy:

```
s3://bucket/events/
  dt=2024-01-15/
    00001.parquet
  dt=2024-01-16/
    00001.parquet
  dt=2024-01-17/
    00001.parquet
```

A query with `WHERE dt = '2024-01-15'` only opens the `dt=2024-01-15/` directory — the other directories are never listed or read. This is **partition pruning**: it happens before any file is opened, at the metadata layer.

**Partition pruning requires:**
- Data written with `.write.partitionBy("dt")`.
- The filter column name matches the partition column exactly.
- The filter uses a literal value (not a UDF or non-deterministic function).

**repartition vs partitionBy on write:**

```python
# repartition(N) — changes number of in-memory partitions (before writing)
df.repartition(10).write.parquet(path)          # writes 10 files
df.repartition(10, "customer_id").write.parquet(path)  # co-locates same customer_id

# partitionBy — creates directory hierarchy on disk
df.write.partitionBy("dt").parquet(path)        # dt= folders; files per partition arbitrary
df.write.partitionBy("dt", "country").parquet(path)  # nested: dt=/country= folders

# Target file size: ~128 MB per file
# Too small → small files problem. Too large → single task bottleneck.
```

**Target partition size:**
`spark.sql.files.maxPartitionBytes` = **128 MB** default. This is the max bytes per partition when reading. Spark splits files at this boundary.

To write ~128 MB files, you need to control the number of files written:
```python
num_files = int(total_size_bytes / (128 * 1024 * 1024)) + 1
df.repartition(num_files).write.parquet(path)
```

**Bucketing:**
Pre-shuffled, sorted files grouped by hash of a column into a fixed number of buckets. Written to a Hive-compatible metastore table.

```python
df.write \
  .bucketBy(64, "customer_id") \
  .sortBy("customer_id") \
  .saveAsTable("events_bucketed")
```

Benefits:
- Joins on `customer_id` between two bucketed-64 tables → **no shuffle** (data already co-located).
- GroupBy on `customer_id` → **no shuffle**.
- Requires both tables bucketed by the same column with the same bucket count.

**The small-files problem:**
Writing many tiny files (< 1 MB) causes:
1. At read time, each file = at minimum one task. 10,000 × 1 MB files = 10,000 tasks with near-zero data → massive scheduler overhead.
2. S3 LIST operations become slow (millions of objects).
3. Parquet footer reads become expensive relative to data reads.

**Fixes:**
```python
# Before writing: coalesce (no shuffle) or repartition (with shuffle)
df.coalesce(100).write.parquet(path)          # reduce files, no shuffle

# At read time, merge small files with AQE
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
# AQE merges small post-shuffle partitions automatically

# maxPartitionBytes: merge small input files into one task up to this size
spark.conf.set("spark.sql.files.maxPartitionBytes", str(128 * 1024 * 1024))

# openCostInBytes: per-file open cost weighting (default 4 MB)
spark.conf.set("spark.sql.files.openCostInBytes", str(4 * 1024 * 1024))
```

### What to look at in the Spark UI

Open `localhost:4040` → **SQL tab** → FileScan node for a partitioned read.

- Look for **`PartitionFilters:`** in the FileScan node details. If your `WHERE dt = '2024-01-15'` appears there, partition pruning is active.
- **`PushedFilters:`** is row-group-level (within a file); `PartitionFilters` is directory-level (before opening any file). Both can appear together.
- In the plan text (`explain()`), look for `numFiles` metric — compare it between the full scan and the pruned scan to confirm directories are being skipped.

> **In interviews:** "I use `partitionBy` on write for time-series data filtered by date. `repartition(N, col)` before write co-locates rows in the same files but doesn't create directory pruning — you get both by combining them: `df.repartition(N, 'dt').write.partitionBy('dt').parquet(path)`. For bucketing: both tables must use the same bucket count on the same key, and you must `saveAsTable` (not write to path) for Spark to know the bucketing metadata. I verify pruning worked by checking `numFiles` in the FileScan node before and after adding the partition filter."

---

## 18. Topic 16 — Shuffle Deep: What Physically Happens

### Concept

A shuffle is the most expensive operation in Spark. Understanding the physical sequence helps you diagnose failures and tune performance.

**Physical shuffle sequence:**

```
Stage N (map side — shuffle write):
  Task writes shuffle data to LOCAL DISK as shuffle block files
  (one file per reducer partition, per map task)
  → BlockManager registers the file locations with the driver's MapOutputTracker

Stage N+1 (reduce side — shuffle read / fetch):
  Each reduce task asks MapOutputTracker: "where are my input blocks?"
  → Fetches blocks from remote executors via HTTP (BlockTransferService)
  → Merges/sorts fetched blocks in execution memory
  → If execution memory fills: SPILL to local disk, then merge from disk
```

**External Shuffle Service (ESS):**
Without ESS, shuffle files live on the executor's JVM process. If the executor dies (GC overhead, OOM, container killed), shuffle files are gone → fetch failures + stage retries.

ESS is a long-running daemon on each worker node (separate from executors) that serves shuffle files even after the executor that wrote them has been released. Required for **dynamic allocation** (executors are released when idle; their shuffle files must remain accessible).

```python
spark.conf.set("spark.shuffle.service.enabled", "true")   # on YARN/EMR this is set at cluster level
```

**Spill:**
When execution memory (shuffle buffers, sort buffers) fills up:
1. Spark serialises the in-progress in-memory data to executor local disk → **Spill (Memory)** metric.
2. At the end of the stage, Spark merges spilled files with remaining in-memory data → **Spill (Disk)** metric.

Spill is not fatal but degrades performance due to extra disk I/O. Fix: increase executor memory, increase number of partitions (smaller per-partition data), or increase `spark.memory.fraction`.

**Fetch failures:**
When a reduce task cannot fetch its shuffle block (executor died, disk full, network partition):
1. Spark marks the fetch failure and retries the reduce task (up to `spark.task.maxFailures = 4`).
2. If the map task's host is gone (executor dead), the entire map stage is resubmitted.
3. ESS prevents this for dynamic allocation scenarios.

**Key shuffle configs:**

```python
spark.conf.set("spark.sql.shuffle.partitions", "200")        # default; tune per job
spark.conf.set("spark.shuffle.compress", "true")             # compress shuffle blocks (default True)
spark.conf.set("spark.shuffle.spill.compress", "true")       # compress spilled data (default True)
spark.conf.set("spark.shuffle.file.buffer", "32k")           # write buffer per shuffle file (default 32k)
spark.conf.set("spark.reducer.maxSizeInFlight", "48m")       # max shuffle read per reduce task at once
spark.conf.set("spark.shuffle.io.maxRetries", "3")           # fetch retry count
spark.conf.set("spark.shuffle.io.retryWait", "5s")           # wait between retries
```

### What to look at in the Spark UI

Open `localhost:4040` → **Stages tab** → click a stage with shuffle activity.

- **Shuffle Write**: bytes written to shuffle files by map tasks. Appears in the stage that PRECEDES the shuffle.
- **Shuffle Read**: bytes fetched from remote executors by reduce tasks. Appears in the stage AFTER the shuffle.
- **Spill (Memory)**: data that was in memory when spill triggered.
- **Spill (Disk)**: data written to disk for spill (always ≤ Spill Memory after compression).
- In the **Tasks** subtable: per-task shuffle read/write size. High variance = skew. One task with 10× shuffle read = key skew.
- Look at the **Summary Metrics** row at the top of the task table — it shows min/25th/median/75th/max. If max >> 75th percentile, you have straggler tasks.

> **In interviews:** "Shuffle fetch failures are usually caused by executors dying during the shuffle read phase — either from OOM or YARN container timeouts. The fix is: enable external shuffle service (so shuffle files outlive the executor), increase executor memory overhead (`spark.executor.memoryOverhead`) to prevent container killing, and reduce task memory pressure by increasing `spark.sql.shuffle.partitions` so each task handles less data."

---

## 19. Topic 17 — Memory Management Deep: Unified Model + OOM Causes

### Concept

**Unified memory model (Spark 1.6+):**

```
JVM Heap (spark.executor.memory, e.g., 8g)
├── Reserved memory: 300 MB (hardcoded — for Spark internal objects)
├── Spark Unified Pool: (heap − 300 MB) × spark.memory.fraction   [default 0.6]
│   ├── Storage region: Unified Pool × spark.memory.storageFraction  [default 0.5]
│   │   Cached RDD/DataFrame blocks live here.
│   │   If execution needs memory, it can EVICT storage blocks.
│   └── Execution region: rest of Unified Pool
│       Shuffle buffers, sort buffers, hash tables, aggregation maps.
│       If storage needs memory AND execution is idle, storage can borrow from execution.
│       But execution can reclaim its memory by evicting storage (not the reverse).
└── User memory: (heap − 300 MB) × (1 − spark.memory.fraction)   [default 0.4]
    Your UDF objects, Kryo buffer objects, Spark internal bookkeeping.
```

**Concrete numbers for 8g executor:**
```
Reserved:    300 MB
Spark pool:  (8192 − 300) × 0.6 = 4735 MB
  Storage:   4735 × 0.5 = 2367 MB
  Execution: 2367 MB
User:        (8192 − 300) × 0.4 = 3157 MB
Overhead:    max(384, 8192 × 0.1) = 819 MB  ← container memory, not JVM heap
Container:   8192 + 819 = ~9 GB
```

**Off-heap memory:**
```python
spark.conf.set("spark.memory.offHeap.enabled", "true")
spark.conf.set("spark.memory.offHeap.size", "2g")  # additional off-heap for Tungsten
```
Off-heap memory lives outside the JVM garbage collector. Reduces GC pauses for large cached datasets. Does not count toward `spark.executor.memoryOverhead`.

**Common OOM causes and fixes:**

| Cause | Symptom | Fix |
|---|---|---|
| `.collect()` on large dataset to driver | Driver OOM (`java.lang.OutOfMemoryError: Java heap space` in driver log) | Use `.write()` instead; never collect > tens of millions rows |
| Broadcast too large | Executor OOM during broadcast | Reduce `autoBroadcastJoinThreshold`; check table size before `broadcast()` |
| Data skew | One executor OOM while others are fine | AQE skew-join; manual salting; increase `spark.sql.shuffle.partitions` |
| Too few partitions | Few large tasks consuming all executor memory | Increase partitions via `repartition()` or raise `spark.sql.shuffle.partitions` |
| Large Python UDFs | Python worker OOM (separate from JVM heap) | Increase `spark.executor.memoryOverhead`; switch to Pandas UDF |
| Container killed by YARN | `Container killed by YARN for exceeding memory limits` in logs | Increase `spark.executor.memoryOverhead` (default 10% is often not enough for PySpark) |
| Cache overflow | `StorageLevel` eviction → recomputation storm | Reduce cached data; switch to `MEMORY_AND_DISK`; increase executor memory |
| Huge aggregation | Sort-based aggregation spilling excessively | Increase `spark.memory.fraction` to 0.7; pre-aggregate with `reduceByKey` before `groupBy` |

**Tuning levers:**

```python
# Increase unified pool fraction (less user memory)
spark.conf.set("spark.memory.fraction", "0.7")

# Protect more of the pool for caching (less execution)
spark.conf.set("spark.memory.storageFraction", "0.4")  # protects 40% of pool for storage

# Prevent container kill (critical for PySpark)
# Set in spark-submit:
# --conf spark.executor.memoryOverhead=2g

# Off-heap for large caches
spark.conf.set("spark.memory.offHeap.enabled", "true")
spark.conf.set("spark.memory.offHeap.size", "4g")
```

### The OOM triage loop — which memory died?

The table above is the *reference*; this is the *method* when a job actually dies. The junior answer is "bump `--executor-memory` and retry." The senior answer starts by asking **which memory ran out**, because driver, executor heap, and the off-heap container are three different problems with three different fixes — and blindly raising executor memory fixes maybe a third of OOMs while hiding skew.

**Step 0 — Read the error. It names the victim:**

| What the log says | Which memory died | Go to |
|---|---|---|
| `OutOfMemoryError: Java heap space` **in the driver log** | Driver JVM heap | §A |
| `ExecutorLostFailure` / `OutOfMemoryError` in an **executor** / `GC overhead limit exceeded` | Executor JVM heap | §B |
| `Container killed by YARN for exceeding memory limits … used X GB of Y GB physical` (heap looks *fine*) | Off-heap / overhead (Python worker, native libs) | §C |

The most common mistake under pressure is treating all three as "add memory." §C in particular is a trap — the JVM heap is healthy; it's the *container* that blew past its limit, so raising `executor-memory` does nothing.

**§A — Driver OOM (almost always self-inflicted).** The driver is the brain; it should never hold data. If it OOM'd, you pulled data to it. First-guess order:

1. **`.collect()` / `.toPandas()` / `.take(huge)`** on a large DataFrame → pulls all rows to the driver JVM. **Fix: write to storage, don't collect.**
2. **Broadcast side too large** — Spark gathers the "small" table *on the driver* before broadcasting. A 2 GB broadcast OOMs the driver before any executor sees it. **Fix:** cap `spark.sql.autoBroadcastJoinThreshold`; only `broadcast()` after checking size.
3. **Giant query plan / too many partitions tracked**, or a driver-side loop doing `.count()`/`.collect()` per iteration.
4. **Only after ruling out the above** — raise `spark.driver.memory`. Raising it first just delays the same crash.

**§B — Executor heap OOM (the common one — usually skew, not size).** Open **Stages → Tasks** for the failing stage and compare **max task vs. median**:

- **One executor dies, the rest are fine → data skew.** That key's partition doesn't fit. **Fix:** salt the hot key, AQE skew join, or broadcast the small side. *Raising executor memory here just moves the cliff.*
- **All executors near-OOM → data-per-task too big.** Too few partitions. **Fix:** raise `spark.sql.shuffle.partitions` / `repartition()`; enable AQE coalesce.
- **GC Time > 10% of task time** → heap pressure short of a hard OOM. **Fix:** `_SER` cache level, fewer cores per executor, or more heap.

**§C — Container killed by YARN/k8s (heap is fine, container isn't).** The classic **PySpark** OOM and the one people misdiagnose: the **Python worker process** (or native lib / off-heap buffer) pushed *total container* memory past the YARN allocation — the container is killed from the outside while the JVM heap is healthy.

1. Raise `spark.executor.memoryOverhead` — the 10% default is routinely too small for PySpark; start at **≥ 2 GB** with wide Python UDFs.
2. **Reduce cores per executor** — each core runs a concurrent Python worker; 5 cores = 5 Python processes sharing the overhead.
3. Replace row-at-a-time Python UDFs with **Pandas/Arrow UDFs or built-ins** (Topic 18).

**Then re-measure — the cliff moves.** Fixing skew (§B) can expose an overhead problem (§C) that was masked; fixing a `.collect()` (§A) can reveal the executors were fine all along. Don't batch memory changes — you won't know which one worked.

### What to look at in the Spark UI

Open `localhost:4040` → **Executors tab**.

- **GC Time** column: if > 10% of Task Time on any executor, that executor is GC-constrained (heap too full).
- **Peak JVM Memory**: compare to `spark.executor.memory` — if it's > 80%, you're close to OOM.
- **Storage Memory** (used/total): if near 100%, cached data is being evicted, which means jobs recompute.
- If an executor disappears from the list mid-job, it was killed (YARN container eviction or GC overhead limit exceeded).

> **In interviews:** "My first question on an OOM is *which* memory died, because the error names it. Driver OOM is almost always a `.collect()` or an oversized broadcast — I write instead of collect and cap the broadcast threshold. Executor OOM I treat as skew until proven otherwise: I compare max-vs-median task in the failing stage, and if one task is 10× the rest I salt or turn on AQE skew join rather than just adding memory, because adding memory to a skew problem only moves the cliff. And the one people miss — `Container killed by YARN` on a PySpark job is *overhead*, not heap: the Python worker blew the container, so I raise `memoryOverhead` to 2g+ and cut cores per executor. I only raise raw executor/driver memory after I've ruled skew and collect out."

---

## 20. Topic 18 — UDFs: Python vs Pandas/Arrow vs Built-ins

### Concept

**Python (row-at-a-time) UDFs — slowest:**

```python
from pyspark.sql.functions import udf
from pyspark.sql.types import DoubleType

@udf(returnType=DoubleType())
def slow_udf(x):
    return x * 1.1

df.withColumn("result", slow_udf(df["amount"]))
```

For each row:
1. JVM serialises the row to Python pickle format.
2. Sends it to a Python worker process via a socket.
3. Python executes the function.
4. Python sends result back via socket.
5. JVM deserialises the result.

This serialisation round-trip is repeated **for every single row**. A 10M-row DataFrame triggers 10M socket calls. Overhead: 5–100× slower than equivalent built-in SQL functions.

Additional cost: Catalyst cannot look inside a Python UDF — the `PushedFilters` optimisation is broken for filter columns that pass through a UDF.

**Pandas (vectorized) UDFs — much faster:**

```python
from pyspark.sql.functions import pandas_udf
import pandas as pd

@pandas_udf(returnType=DoubleType())
def fast_udf(x: pd.Series) -> pd.Series:
    return x * 1.1

df.withColumn("result", fast_udf(df["amount"]))
```

How it works:
- Spark collects a **batch** of rows into an Apache Arrow buffer.
- Sends the entire Arrow buffer to the Python worker as a `pandas.Series` (zero-copy deserialization via Arrow).
- Python executes the function on the whole Series at once (vectorized).
- Result Arrow buffer is returned and converted back.

Speedup: typically 5–100× over row-at-a-time UDFs because:
1. Far fewer serialisation calls (one per batch, not one per row).
2. Arrow's columnar binary format is compact and CPU-cache-friendly.
3. Pandas operations are themselves vectorized C code.

**Pandas UDF types:**

```python
# Series → Series (most common: column transformation)
@pandas_udf(DoubleType())
def transform(s: pd.Series) -> pd.Series: ...

# Series → scalar (aggregate)
@pandas_udf(DoubleType(), PandasUDFType.GROUPED_AGG)
def custom_agg(s: pd.Series) -> float: ...

# Iterator of Series → Iterator of Series (for stateful/model inference)
def predict(iterator):
    model = load_model()  # loaded once per partition, not per row
    for batch in iterator:
        yield model.predict(batch)
df.mapInPandas(predict, schema=df.schema)
```

**The golden rule:** Always prefer built-in Spark SQL functions.

```python
# Built-in: fast, Catalyst-optimized, pushdown-compatible
from pyspark.sql import functions as F
df.withColumn("result", F.col("amount") * 1.1)

# If no built-in exists → Pandas UDF
# If Pandas UDF can't express it → row UDF (last resort)
```

**Built-in functions that commonly replace UDFs:**
`F.when`, `F.regexp_extract`, `F.regexp_replace`, `F.date_format`, `F.to_date`, `F.datediff`, `F.array_contains`, `F.explode`, `F.struct`, `F.map_from_entries`, `F.transform` (array transform), `F.aggregate` (array fold), `F.exists`, `F.forall`

### What to look at in the Spark UI

Open `localhost:4040` → **SQL tab** → click the query that uses a UDF.

- A Python UDF appears as `BatchEvalPython` or `EvalPython` node in the physical plan — it is **outside** the `WholeStageCodegen` box (cannot be fused).
- A Pandas UDF appears as `ArrowEvalPython` — also outside codegen, but much faster at runtime.
- Built-in functions appear **inside** the `WholeStageCodegen` box.
- In Stages tab: a row UDF stage will show very high **Task Duration** relative to data size. Check the executor logs — you'll see `Python worker started on port XXXX` messages for each partition.

> **In interviews:** "My migration path: identify which UDFs are row-at-a-time, profile the stage (Task Duration vs data size), then replace with built-ins first. Anything that can't be expressed in built-ins gets a Pandas UDF. I benchmarked a 200M-row pipeline: replacing 3 Python UDFs with built-in equivalents cut the job from 45 min to 8 min. The Arrow batch size is controlled by `spark.sql.execution.arrow.maxRecordsPerBatch` (default 10000)."

### The serialization tax — Arrow beyond UDFs (companion to THE FIRST PRINCIPLE)

The Python-UDF slowdown above is one instance of a general rule: **serialization/deserialization is a tax every time data crosses a boundary** — language↔language (JVM↔Python), machine↔machine, disk↔memory. It's the *transcoding* cousin of "communication is the bottleneck" ([First Principle](#the-first-principle--the-one-idea-behind-spark-mpp-and-scale)): even when data barely moves, re-encoding it at the boundary costs.

**Apache Arrow** is the fix: **one standardized columnar in-memory layout that many languages/tools agree on.** Because everyone shares the layout, crossing a boundary needs *no transcoding* — you hand over the same bytes (zero-copy). The Pandas-UDF speedup above is exactly this at the JVM↔Python boundary. Two more places it matters for a DE:

- **Across machines — Arrow Flight vs ODBC/JDBC.** Pulling a large result over **ODBC/JDBC** transcodes **row-by-row** with per-driver overhead — fine for a few rows, terrible for bulk analytics extracts. **Arrow Flight** is an RPC framework that streams **columnar Arrow batches with no transcoding** → far higher throughput; **Arrow Flight SQL** is the DB-protocol version meant to replace ODBC/JDBC for analytics. Interview line: *"For bulk data movement I'd reach for Arrow Flight over JDBC — JDBC serializes row-at-a-time, Flight streams Arrow batches zero-copy."*
- **Disk↔memory — mmap.** Arrow's on-disk IPC/Feather format *is* its memory layout, so you can **memory-map a file and read it zero-copy** — no deserialization, the OS pages it in. Parquet (on-disk columnar) ↔ Arrow (in-memory columnar) are siblings, so the conversion is cheap.

**Small note — zero-copy serialization formats (background, not DE-core):** the same idea shows up in API/message formats. **Protobuf / JSON** require a **decode step** that parses bytes into language objects (allocates). **FlatBuffers** (Google) and **Cap'n Proto** (by Protobuf's original author) are **zero-copy**: the wire format *is* the memory layout, so you read fields directly via offsets with no parse — Cap'n Proto's pitch is literally "no encode/decode step." Trade-off: slightly larger on the wire, but zero parse cost — wins for large, repeatedly-read, or mmap'd messages and latency-critical APIs. A DE loop won't quiz you on these; just know the one-liner ("wire = memory layout → no parse"). It's SWE/infra territory, not pipeline work.

---

## 21. Topic 19 — File Formats: Parquet / ORC / Avro + Delta / Iceberg / Hudi

### Concept

**Columnar formats (Parquet, ORC):**

Data is stored column by column, not row by row:
```
Row store:  [id=1, name="Alice", amount=100] [id=2, name="Bob", amount=200] ...
Column store: [id: 1,2,3,...] [name: Alice,Bob,...] [amount: 100,200,...]
```

Benefits for analytics:
- Projection pushdown: only read the columns you need.
- Better compression: same-type values compress better than mixed rows.
- Vectorized reads: read entire column chunk in one I/O.
- Predicate pushdown: per-column min/max statistics in metadata.

**Parquet vs ORC vs Avro:**

| | Parquet | ORC | Avro |
|---|---|---|---|
| Layout | Columnar | Columnar | Row |
| Ecosystem | Spark/Hive/Presto/Flink — universal | Hive-native, good on EMR | Kafka, schema registry, streaming |
| Predicate pushdown | Row group min/max | ORC stripe statistics | No |
| Schema evolution | Add nullable columns at end; rename not supported | Similar | Flexible via schema registry |
| Splittable | Yes (row group boundaries) | Yes (stripes) | Yes (with sync markers) |
| Best for | Analytical reads, wide tables | Hive-heavy stacks | Streaming, row-level ops, Kafka |

**Compression options:**

```python
# Writing with compression codec
df.write.option("compression", "snappy").parquet(path)   # fast, moderate ratio
df.write.option("compression", "zstd").parquet(path)     # better ratio, Spark 3.2+
df.write.option("compression", "gzip").parquet(path)     # best ratio, slowest
df.write.option("compression", "none").parquet(path)     # fastest write, large files

# Default: snappy for Parquet (good balance of speed and size)
```

**Schema evolution with Parquet:**
```python
# Reading files with different schemas → mergeSchema
df = spark.read.option("mergeSchema", "true").parquet(path)

# New nullable column added to later files → safe
# Column removed → reads as null for old files
# Column renamed → treated as two different columns (old missing, new null in old files)
# Type changed → error unless cast-compatible
```

**Open table formats (brief):**

| | Delta Lake | Apache Iceberg | Apache Hudi |
|---|---|---|---|
| Storage layer | Parquet + `_delta_log/` JSON/Parquet transaction log | Parquet/ORC/Avro + Avro manifest files | Parquet/ORC + `.hoodie/` metadata |
| ACID | Yes | Yes | Yes |
| Time travel | Yes (version/timestamp) | Yes (snapshot ID/timestamp) | Yes (commits) |
| Schema evolution | Yes (add/drop/rename columns) | Yes (full evolution) | Yes |
| Partition evolution | Limited (requires rewrite) | Yes (hidden partitioning, no data rewrite) | Yes |
| MERGE/upsert | Yes | Yes | Native focus (record-level index) |
| Multi-engine | Databricks best; OSS Spark/Flink | Spark/Flink/Trino/Dremio — best interop | Spark/Flink; Hudi-specific features |
| Streaming writes | Yes | Yes | Optimised for incremental |

> **In interviews:** "For Spark on EMR doing batch ETL, I default to Parquet with snappy or zstd. For datasets requiring upserts, time travel, or concurrent writes from multiple jobs, I choose Delta Lake on Databricks or Iceberg on EMR/Athena. Avro goes to Kafka/schema registry scenarios. The key interview point: columnar formats enable Catalyst's predicate and projection pushdown — row formats like Avro or CSV bypass those optimisations because there's no column statistics metadata."

---

## 22. Topic 20 — Dynamic Allocation & Executor Sizing on EMR

### Concept

**Dynamic allocation** lets Spark scale executor count up and down at runtime based on task queue depth:

```python
spark.conf.set("spark.dynamicAllocation.enabled", "true")
spark.conf.set("spark.dynamicAllocation.minExecutors", "2")
spark.conf.set("spark.dynamicAllocation.maxExecutors", "50")
spark.conf.set("spark.dynamicAllocation.initialExecutors", "5")
spark.conf.set("spark.dynamicAllocation.executorIdleTimeout", "60s")   # release idle executor after 60s
spark.conf.set("spark.dynamicAllocation.schedulerBacklogTimeout", "1s")  # request new executor after 1s backlog
```

**Requires:** External shuffle service (`spark.shuffle.service.enabled=true`). On EMR this is enabled at cluster level by default.

**Executor sizing rule of thumb for EMR on EC2:**

Target: leave 1 core per node for OS/Hadoop daemons.

For an `r5.4xlarge` (16 vCPU, 128 GB RAM):
```
Usable cores per node: 16 − 1 = 15
Cores per executor: 5  (sweet spot: >5 wastes HDFS throughput; <5 underuses parallelism)
Executors per node: 15 / 5 = 3
Memory per executor: (128 GB − overhead per node) / 3

# Practical formula
executor_memory = floor(node_memory_gb * 0.9 / executors_per_node)  # leave 10% for OS
memoryOverhead = max(0.384, executor_memory * 0.1)
# For 128 GB node, 3 executors: executor_memory ≈ 38 GB, overhead ≈ 3.8 GB
```

**Typical spark-submit for EMR:**
```bash
spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --num-executors 30 \
  --executor-cores 5 \
  --executor-memory 38g \
  --driver-memory 8g \
  --driver-cores 4 \
  --conf spark.executor.memoryOverhead=4g \
  --conf spark.sql.shuffle.partitions=600 \
  --conf spark.dynamicAllocation.enabled=false \  # disable if using fixed num-executors
  --conf spark.sql.adaptive.enabled=true \
  my_job.py
```

**When to use dynamic allocation vs fixed executors:**
- **Dynamic allocation**: long-lived clusters with multiple concurrent jobs; bursty workloads; interactive notebooks.
- **Fixed executors**: performance-critical batch jobs where you know the cluster size; avoids ramp-up latency at job start; simpler to reproduce.

**Key EMR-specific configs:**
```python
# On EMR with YARN, set these at the EMR configuration level:
# "spark.shuffle.service.enabled": "true"
# "spark.dynamicAllocation.enabled": "true"
# At submit time, override per-job:
# --conf spark.sql.shuffle.partitions=<2x to 3x executor cores total>
```

### What to look at in the Spark UI

Open `localhost:4040` → **Executors tab**.

- With dynamic allocation enabled: watch executors appear and disappear as stages run. The **Dead** executor count increases as idle executors are released.
- Active executor count during the heaviest stage tells you the actual parallelism used.
- Compare **Task Time** across executors — uneven distribution means some executors are over-allocated (too few tasks per executor core).
- Ideal: Task Time is roughly proportional to executor core count.

> **In interviews:** "My default on EMR: 5 cores per executor, calculate executor count from cluster size, set `spark.sql.shuffle.partitions` to 2–3× total executor cores. For a 10-node r5.4xlarge cluster (3 executors × 10 nodes = 30 executors × 5 cores = 150 cores), I set shuffle.partitions=300. Dynamic allocation is useful for shared clusters but I turn it off for production batch jobs — I want predictable startup time and known resource consumption."

---

## 23. Topic 21 — Structured Streaming (Interview Coverage)

### Concept

Structured Streaming is Spark's model for continuous processing. It treats an incoming data stream as an unbounded table that grows over time. Each **trigger** interval processes a micro-batch of new rows and appends results to the output.

**Execution model:**

```
Trigger interval (e.g., every 10s):
  1. Read new offsets from source (Kafka, S3, socket)
  2. Process the micro-batch as a regular Spark DataFrame job
  3. Write results to sink (S3, Kafka, console, Delta)
  4. Commit offsets to checkpoint
```

**Triggers:**

```python
# Default: process as fast as possible (micro-batches back-to-back)
query = df.writeStream.trigger(processingTime="0 seconds").start()

# Fixed interval
query = df.writeStream.trigger(processingTime="10 seconds").start()

# One-time (process all available data, then stop)
query = df.writeStream.trigger(once=True).start()

# Continuous (experimental, sub-ms latency, limited operators)
query = df.writeStream.trigger(continuous="1 second").start()
```

**Output modes:**

| Mode | When to use | Semantics |
|---|---|---|
| `append` | Only new rows added to output | Only rows that will never change. Default for non-aggregating queries and aggregations with watermarking. |
| `update` | Changed rows sent to sink | Only rows that changed since last trigger. Requires stateful aggregation. |
| `complete` | Full result table every trigger | Entire aggregation result. Only for aggregations. Expensive on large state. |

**Watermarking (event-time late data):**

```python
# Tell Spark: data can arrive up to 10 minutes late.
# State older than (max_event_time − 10 min) is safe to expire.
df.withWatermark("event_time", "10 minutes") \
  .groupBy(F.window("event_time", "5 minutes"), "user_id") \
  .agg(F.count("*").alias("cnt")) \
  .writeStream \
  .outputMode("append") \   # append only after window closes + watermark passes
  .format("parquet") \
  .option("checkpointLocation", "/tmp/checkpoints/") \
  .start()
```

**Checkpointing:**
Spark writes two types of checkpoint data:
1. **Offset log**: which source offsets were processed in each micro-batch (so restart picks up where it left off).
2. **State store**: for stateful operations (aggregations, joins), the running state is checkpointed to durable storage so state is not lost on restart.

```python
query = df.writeStream \
  .option("checkpointLocation", "s3://my-bucket/checkpoints/my-query/") \
  .start()
```

**Stateful operations** (accumulate state across micro-batches):
- `groupBy` + `agg` with event-time windows
- `dropDuplicates` with event-time watermark
- `mapGroupsWithState` / `flatMapGroupsWithState` (arbitrary state — Scala/Python)
- Stream-stream joins (both sides are streams)

### Reading from / writing to Kafka

Kafka is the most common Structured Streaming source and sink. Add the connector package at submit time: `--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3` (version must match your Spark build).

**Read (source):**

```python
raw = (spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "broker1:9092,broker2:9092")
    .option("subscribe", "user_events")          # or subscribePattern / assign
    .option("startingOffsets", "latest")          # "earliest" to replay from the start
    .option("maxOffsetsPerTrigger", 500000)       # cap micro-batch size = backpressure
    .load())
```

Kafka hands you a fixed schema — `key`, `value` (both **binary**), `topic`, `partition`, `offset`, `timestamp`. You parse `value` yourself:

```python
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StringType, TimestampType

schema = StructType().add("user_id", StringType()).add("event_type", StringType()).add("event_time", TimestampType())

events = (raw
    .select(F.from_json(F.col("value").cast("string"), schema).alias("e"),
            F.col("timestamp").alias("kafka_ts"))
    .select("e.*", "kafka_ts"))
```

**Write (sink)** — the sink expects columns named `key` and `value`:

```python
(events
    .select(F.col("user_id").alias("key"),
            F.to_json(F.struct("*")).alias("value"))
    .writeStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "broker1:9092")
    .option("topic", "enriched_events")
    .option("checkpointLocation", "s3://bucket/chk/enriched/")
    .start())
```

- **`startingOffsets`** only applies on the *first* run with a fresh checkpoint. After that, the checkpoint's offset log is the source of truth and this option is ignored — to truly replay, point at a **new** `checkpointLocation` (this is the Kappa "new consumer group / replay" idea from [17](17_de_system_design_framework.md#8-kappa-architecture), expressed in Spark).
- **`maxOffsetsPerTrigger`** is your throttle. Without it, the first batch after downtime tries to read the entire backlog at once and the executor OOMs.

### Exactly-once: what Spark actually guarantees

Spark's checkpoint gives **exactly-once on the source side** — offsets are committed only after the batch's output is durably written, so on restart it reprocesses any uncommitted batch. But **end-to-end exactly-once also depends on the sink**:

| Sink | Guarantee | Why |
|---|---|---|
| **File / Delta / Parquet** | **Exactly-once** | Each batch commits atomically with a batch ID; a replayed batch overwrites the same files rather than duplicating |
| **Kafka sink** | **At-least-once** | Producer retries can write a record twice; consumers must dedup on a business key (or use a transactional downstream) |
| **`foreachBatch` custom** | **You own it** | Exactly-once only if your write is idempotent (e.g. MERGE on a key) or transactional |

The senior framing: *"checkpoint + an idempotent or transactional sink = exactly-once; checkpoint + a non-idempotent sink = at-least-once, so I dedup downstream."*

### `foreachBatch` — the escape hatch for upserts and multi-sink

The native streaming sinks only support `append` / `update` / `complete`. There is **no streaming MERGE**. To **upsert** a stream into a Delta table — or write one batch to two places — use `foreachBatch`, which hands you each micro-batch as an *ordinary batch DataFrame*:

```python
from pyspark.sql.window import Window
from delta.tables import DeltaTable

def upsert_to_delta(micro_batch_df, batch_id):
    # 1) dedup within the batch on the natural key
    deduped = (micro_batch_df
        .withColumn("rn", F.row_number().over(
            Window.partitionBy("user_id").orderBy(F.col("kafka_ts").desc())))
        .filter("rn = 1").drop("rn"))

    # 2) MERGE into the target — idempotent, so a replayed batch_id is safe
    (DeltaTable.forName(spark, "silver.user_state").alias("t")
        .merge(deduped.alias("s"), "t.user_id = s.user_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())

(events.writeStream
    .foreachBatch(upsert_to_delta)
    .option("checkpointLocation", "s3://bucket/chk/user_state/")
    .trigger(processingTime="1 minute")
    .start())
```

Why `foreachBatch` matters in interviews: (1) it's how you do **upserts/SCD into Delta** from a stream; (2) the `batch_id` is re-delivered on failure, so making the write **idempotent** (MERGE, or `INSERT OVERWRITE` of a partition) is what buys you exactly-once on an otherwise at-least-once path; (3) it lets you **fan out** one batch to several sinks (e.g. Delta + a Redis serving layer) in one place.

> **In interviews:** "Structured Streaming is micro-batch by default — not truly continuous. Latency is one trigger interval (typically 1–10s), not sub-second. For sub-second latency you need Continuous Processing mode, which only supports simple map operations. In interviews I'm asked about watermarking: it solves the problem of 'when do we finalize a window?' The answer is: when the watermark (max event time seen − allowed lateness) passes the window end time. Until then, Spark holds the window state in memory. Setting a watermark too large wastes memory; too small loses late data."

---

## 24. Performance Tuning Checklist

Work through this in order on any slow Spark job.

**1. Enable AQE (if not already)**
```python
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
```

**2. Check shuffle partitions**
- Open SQL tab → count `Exchange` nodes → each is a shuffle.
- If `spark.sql.shuffle.partitions=200` but data is small: reduce to 10–50.
- If data is large and tasks are slow: increase to 500–2000.
- With AQE on, leave at 200 and let AQE coalesce.

**3. Diagnose the slowest stage**
- Stages tab → sort by Duration → click slowest stage.
- **Skew check**: task duration max >> median → skew. Enable AQE skew-join or salt.
- **GC check**: GC Time > 10% of Task Time → heap pressure. Increase executor memory or reduce tasks per executor.
- **Spill check**: Spill (Memory) > 0 → execution memory too small. Increase executor memory or increase shuffle partitions.

**4. Verify filter and projection pushdown**
- SQL tab → FileScan node → check `PushedFilters` is not empty.
- Check `ReadSchema` includes only the columns you need (no `SELECT *`).
- If filters aren't pushing: replace UDFs on filter columns with native expressions.

**5. Check join strategies**
- SQL tab → look for `SortMergeJoin` where `BroadcastHashJoin` could work.
- Use `broadcast()` hint for known-small tables.
- Check for accidental `BroadcastNestedLoopJoin` (non-equi join on large table).

**6. Check small files on read**
- Stages tab → Tasks count >> data suggests many tiny files.
- Increase `spark.sql.files.maxPartitionBytes` (default 128 MB) to merge small files into fewer tasks.

**7. Check executor memory overhead (PySpark)**
- If containers are being killed by YARN: `grep "Container killed" driver logs`.
- Increase `spark.executor.memoryOverhead` to 2–4g for PySpark jobs.

**8. Check for UDFs slowing stages**
- SQL tab → look for `BatchEvalPython` / `EvalPython` nodes outside WholeStageCodegen boxes.
- Replace row UDFs with Pandas UDFs or built-in functions.

**9. Check caching efficiency**
- Storage tab → if `Fraction Cached < 1.0`, the cache doesn't fit → switch to `MEMORY_AND_DISK_SER` or drop the cache.

**10. Check input data format**
- CSV/JSON reads are slow (no pushdown, row-by-row parsing).
- Convert to Parquet. Partition by common filter columns. Enable `mergeSchema=false` unless needed.

---

## 25. Common Errors → Fixes Table

| Error / Symptom | Root Cause | Fix |
|---|---|---|
| `java.lang.OutOfMemoryError: Java heap space` on executor | Task processing data larger than executor's execution memory | Increase `--executor-memory`; increase `spark.sql.shuffle.partitions` to reduce per-task data; check for data skew |
| `java.lang.OutOfMemoryError: Java heap space` on driver | `.collect()` / `.toPandas()` pulling too much data to driver | Replace `.collect()` with `.write()`; never collect > millions of rows |
| `Container killed by YARN for exceeding memory limits` | Python worker memory or native library memory pushing total container memory over YARN limit | Increase `spark.executor.memoryOverhead` (set to 2–4g for PySpark) |
| `FetchFailed` / `Could not find block` | Executor died while shuffle files were being fetched by downstream tasks | Enable External Shuffle Service; increase `spark.executor.memoryOverhead`; check for GC overhead causing executor timeout |
| Tasks straggling (one task 10× median duration) | Data skew on join or groupBy key | Enable AQE skew-join (`spark.sql.adaptive.skewJoin.enabled=true`); manual salting; increase shuffle partitions |
| Thousands of tiny files on write | Writing with too many partitions / no coalesce before write | `df.coalesce(N).write.parquet(path)` where N = target_size / 128 MB; use `repartition(N)` if balance matters |
| `Spill (Memory)` in Stages tab | Per-task shuffle/sort buffers exceed execution memory | Increase executor memory; increase `spark.sql.shuffle.partitions` (smaller per-partition data); increase `spark.memory.fraction` |
| Python UDF stage very slow | Row-at-a-time serialisation overhead | Replace with built-in `F.*` functions; migrate to `@pandas_udf` for batch processing |
| `BroadcastNestedLoopJoin` in physical plan | Non-equi join condition; one side broadcast | Add an equi-join key if possible; if unavoidable, ensure the broadcast side is tiny; alert if both sides are large |
| Stage retried multiple times | Intermittent executor failures (transient OOM, GC overhead limit) | Increase `spark.executor.memoryOverhead`; increase `spark.task.maxFailures` to 8; investigate GC pressure in Executors tab |
| `GC overhead limit exceeded` on executor | JVM spending > 98% of time in GC | Increase executor memory; reduce tasks per executor (fewer concurrent tasks = less heap pressure per task); switch cache to `_SER` level |
| `spark.sql.shuffle.partitions=200` with small data | 200 tasks with near-zero data → scheduler overhead | Reduce to 10–50; or enable AQE partition coalescing |

---

## 26. Scenario: Slow Pipeline Diagnosis

**Situation:** A Spark job on S3 Parquet data is running 4 hrs. Management wants it under 30 min. You're the lead.

**Step 1 — Look at Jobs tab.** How many jobs? How many stages? If 40+ stages, there are too many shuffles — find the wide operations and eliminate unnecessary ones.

**Step 2 — Look at Stages tab, sort by Duration.** Find the slowest stage. Click it.

**Step 3 — Look at Tasks in the slow stage.** Are task durations uniform or is one task 10x longer?
- **Uniform slowness** → the whole stage is I/O or CPU bound. Check Shuffle Read (maybe too much data shuffling). Check GC Time (maybe heap pressure).
- **One straggler** → skew. Look at its Shuffle Read Size vs others. Enable AQE if not on, or add salting.

**Step 4 — Check FileScan node in SQL tab.** Is `PushedFilters` empty? You may be reading all row groups. Add partitioning or fix the filter type.

**Step 5 — Check if `spark.sql.shuffle.partitions` is at 200 with small data.** 200 tiny tasks waste scheduling overhead. Set it to match your actual partition count (or enable AQE to auto-coalesce).

**Step 6 — Check broadcast join opportunity.** Any join against a table < 100 MB that shows SortMergeJoin in the plan? Force a broadcast.

**Result:** In real pipelines, these six checks fix 90% of Spark performance problems.

---

## 27. Interview Tips Cheatsheet

| Topic | The answer interviewers want to hear |
|---|---|
| Catalyst | "Four plans: parsed → analyzed → optimized → physical. explain(extended=True) shows all four. I check it to confirm filter pushdown happened." |
| Stages | "A stage boundary = a shuffle = a wide dependency. Stage count = wide operations + 1." |
| Shuffle cost | "Shuffle = disk write + network transfer + disk read. Most expensive Spark operation. I minimise it by filtering early and broadcasting small tables." |
| repartition vs coalesce | "repartition = wide (shuffle), balanced. coalesce = narrow, no shuffle, potentially uneven. I use coalesce before writing to reduce files." |
| shuffle.partitions | "Default 200. Too many for small data. I set it lower or enable AQE to auto-coalesce." |
| Skew | "I diagnose via task duration variance in the Spark UI. Fix: AQE skew-join (automatic in Spark 3.x) or manual salting." |
| AQE | "Three features: partition coalescing, skew-join split, dynamic join switch. Enabled by default Spark 3.2+. I keep it on and let it tune partition counts at runtime." |
| Broadcast join | "autoBroadcastJoinThreshold defaults to 10 MB. I use broadcast() explicitly for known-small tables up to ~200 MB with sufficient executor memory." |
| Caching | "Cache when a DataFrame is used in 2+ actions. Check Storage tab to confirm. Unpersist after." |
| WholeStageCodegen | "Fuses operators into one compiled function. Lightning bolt in SQL tab. Eliminates virtual dispatch per row." |
| Memory model | "fraction=0.6, storageFraction=0.5, 300 MB reserved. Overhead = max(384 MB, 10% of executor mem). High GC Time = heap constrained." |
| Parquet pushdown | "PushedFilters in FileScan node = predicate pushdown working. ReadSchema = projection pushdown. UDFs on filter columns break pushdown." |

---

## 28. Q&A — Deep Dives

**Q1: Walk me through how Spark picks a join strategy and what you do when it picks the wrong one.**

Spark's decision tree: if the smaller side is below `spark.sql.autoBroadcastJoinThreshold` (default 10 MB) Spark chooses BroadcastHashJoin. If not, and `spark.sql.join.preferSortMergeJoin` is true (default), it chooses SortMergeJoin. ShuffleHashJoin is chosen when one partition fits in memory and SMJ is disabled. BroadcastNestedLoopJoin is a last resort for non-equi joins.

The problem: Spark's size estimate comes from catalog statistics, which are often stale. After a large filter, the estimated size may still be the pre-filter table size, so Spark chooses SMJ when BHJ would be safe. Fix: use `broadcast()` hint explicitly when you know the actual size. To verify: check `explain()` for the join node name and Exchange count. If I see 2 Exchange nodes on a join where one side is < 500 MB after filtering, I add `broadcast()`. I never blindly set `autoBroadcastJoinThreshold` to 500 MB globally — that can cause executor OOM when an unexpected large table gets broadcast.

---

**Q2: Describe an OOM scenario you have seen and how you diagnosed and fixed it.**

Common case: "Container killed by YARN for exceeding memory limits." This is not a Java heap OOM — it is the OS killing the container because total process memory exceeded the YARN allocation. The JVM heap (`spark.executor.memory`) was fine, but the Python worker process memory plus JVM overhead exceeded `spark.executor.memory + spark.executor.memoryOverhead`.

Diagnosis steps:
1. Check YARN ResourceManager logs for `Container killed` + container ID.
2. Match container ID to executor ID in the Spark UI Executors tab.
3. Check whether the killed executor was running Python UDF tasks (look for `BatchEvalPython` in SQL tab).
4. Calculate: `executor_memory + memoryOverhead` vs actual container usage.

Fix: set `spark.executor.memoryOverhead` to at least 2g for PySpark jobs, 4g if heavy Python UDFs are used. Alternatively, migrate UDFs to Pandas UDFs (they use Arrow buffers rather than per-row Python objects, reducing peak Python worker memory).

---

**Q3: What happens physically during a shuffle? Why do fetch failures occur and how do you prevent them?**

Map tasks write shuffle data to local disk in the form of shuffle block files — one file per downstream reducer partition, per map task. The driver's `MapOutputTracker` records the location of each block. Reduce tasks query the tracker, then fetch their blocks directly from the executor's `BlockManager` via HTTP.

Fetch failures occur when:
- The executor that wrote the shuffle files has died (GC overhead limit, OOM, container killed).
- The shuffle files have been deleted because the executor was released (dynamic allocation without External Shuffle Service).
- The network is partitioned and retries exhaust (`spark.shuffle.io.maxRetries`).

Prevention:
- Enable External Shuffle Service so shuffle files outlive the executor.
- Increase `spark.executor.memoryOverhead` to prevent container killing.
- Increase `spark.shuffle.io.maxRetries` and `spark.shuffle.io.retryWait` for transient network issues.
- Increase executor memory or shuffle partitions to prevent the GC that kills executors.

---

**Q4: Why are Python UDFs slow, and when is it acceptable to use them?**

Each call to a Python UDF crosses the JVM-Python boundary: the JVM serialises each row to Python pickle format, sends it via a local socket to a Python worker process, the worker deserialises and executes the function, serialises the result, and sends it back. This round-trip happens once per row. On a 100M-row DataFrame, that is 100M serialise-socket-deserialise cycles.

Additional cost: Catalyst cannot optimise inside a UDF. If you filter on a UDF-processed column, the filter does not push to Parquet — the entire file is read into JVM memory, then filtered in Python.

Pandas UDFs (vectorized UDFs) send entire Arrow-encoded batches, reducing the boundary crossings to one per batch (default batch size = `spark.sql.execution.arrow.maxRecordsPerBatch` = 10000). Speedup is 5–100×.

Acceptable uses of row UDFs:
- The logic genuinely cannot be expressed with built-ins or Pandas operations.
- The column is not a filter column (so predicate pushdown is not affected).
- The dataset is small and the UDF is not the bottleneck.

I treat row UDFs as a last resort and always profile before and after.

---

**Q5: How do you control the number of output files when writing to S3 Parquet, and what is the target file size?**

Target file size: ~128 MB per file. This matches `spark.sql.files.maxPartitionBytes` (the read-side partition size) and is a sweet spot for Parquet — large enough to amortise S3 LIST and open overhead, small enough for parallel reads.

To control file count:
```python
# Calculate target file count from estimated output size
target_files = max(1, int(estimated_output_bytes / (128 * 1024 * 1024)))
df.repartition(target_files).write.parquet(path)   # balanced, costs a shuffle
# OR
df.coalesce(target_files).write.parquet(path)      # no shuffle, potentially uneven sizes
```

When writing with `partitionBy`, each directory partition is written independently. If a partition is large (e.g., `dt=2024-01-15` has 10 GB), you need multiple files within it:
```python
# Repartition within each partition column value
df.repartition(target_files_per_dt, "dt").write.partitionBy("dt").parquet(path)
```

AQE's partition coalescing merges small post-shuffle partitions at read time but does not fix already-written small files on disk. For existing small files, use a compaction job: read the directory, coalesce, rewrite.

---

**Q6: Explain dynamic allocation. Why does it require the External Shuffle Service?**

Dynamic allocation allows Spark to request additional executors when tasks are queued (`schedulerBacklogTimeout` after the backlog forms) and release executors that have been idle for `executorIdleTimeout`. This saves cluster resources when a job has varying load (e.g., a heavy join stage followed by a light write stage).

The dependency on External Shuffle Service: when dynamic allocation releases an idle executor, that executor's JVM process is killed. Its shuffle files — which downstream reduce tasks may still need to fetch — would be gone. ESS is a persistent daemon on each worker node (separate from executor JVMs) that holds shuffle files and serves them to reduce tasks even after the executor that wrote them has been terminated. Without ESS, releasing an executor mid-job would cause fetch failures on any stage that reads from that executor's shuffle output.

On EMR, ESS is enabled at the cluster level in the `spark-defaults` classification. On k8s, ESS is more complex (requires a per-node DaemonSet); many teams use shuffle-aware scheduling or remote shuffle services (e.g., Uber's RSS, Databricks' shuffle service) instead.

---

**Q7: How does Spark handle late-arriving data in Structured Streaming, and what is the trade-off in watermark setting?**

Structured Streaming processes event-time windows (e.g., "count events per 5-minute window"). The problem: events arriving at Spark may be delayed — a mobile app event timestamped at 10:00 arrives at Kafka at 10:12. Without handling this, the 10:00–10:05 window might have been emitted already, missing those events.

Watermarking solves this: `withWatermark("event_time", "10 minutes")` tells Spark that data can arrive up to 10 minutes late. Spark computes the watermark as `max(event_time seen) − 10 minutes`. Any event older than the watermark is dropped. Windows whose end time is before the watermark are finalized and emitted (in `append` output mode).

Trade-off:
- **Watermark too small**: late events are dropped; results are incomplete but state is small.
- **Watermark too large**: late events are accepted; results are more complete but state grows (Spark holds open windows longer in memory/checkpoint storage) and end-to-end latency for finalizing a window increases.

In practice, I set the watermark to the 99th percentile latency of the upstream pipeline, monitor the `stateOperator` metrics in the streaming query progress (rows dropped late, watermark value), and alert if dropped-late rate exceeds a threshold.

---

**Q8: You have a join between a 500 GB fact table and a 2 GB dimension table. AQE is on. Walk me through what Spark does and what you'd tune.**

1. Spark initially plans the join as SortMergeJoin (both sides exceed `autoBroadcastJoinThreshold` of 10 MB at plan time).
2. Stage 0 and Stage 1 run (shuffle both sides by join key). After Stage 1 completes, AQE observes actual partition sizes.
3. AQE checks: is the dimension side small enough for BroadcastHashJoin at runtime? The threshold for dynamic switching is `autoBroadcastJoinThreshold`. Default 10 MB is usually too small for a 2 GB table after shuffling into 200 partitions (~10 MB each). AQE may switch here if per-partition size < threshold.
4. If AQE doesn't switch: I add an explicit `broadcast()` hint on the dimension table. The 2 GB limit is within typical executor memory for a production cluster with 10+ GB executors. Risk: if my 2 GB estimate is wrong (filter didn't push, actual size is larger), executors OOM.

Tuning steps:
- Check actual shuffle write size for the dimension side in Stages tab.
- If < 500 MB after shuffle, add `broadcast()` hint to force BHJ.
- If skew exists on the fact side (one join key is huge): AQE skew-join splits the skewed partition. Check the Stages tab for sub-tasks created by AQE.
- Set `spark.sql.shuffle.partitions` to 2–3× executor cores (e.g., 300 for a 100-core cluster) to avoid 500 GB shuffled into 200 giant partitions.

---

**Q9: What is the difference between `repartition(N, "col")` and `partitionBy("col")` on write, and when do you use each?**

`repartition(N, "col")` is an in-memory operation (a wide transformation) that reshuffles data so that all rows with the same `col` value go to the same Spark partition (using a hash of `col`). It creates N in-memory partitions. The resulting Parquet files are co-located by `col` value but stored in a flat directory — no folder hierarchy. This is useful before a join (so rows with the same key are already on the same executor) or when you want controlled file sizes without folder partitioning.

`partitionBy("col")` on write creates a directory hierarchy (`col=value/file.parquet`) that Spark's partition pruner understands. It does not control the number of files within each directory — each directory gets as many files as there were Spark tasks writing to that partition value. If `col` has high cardinality, you get many tiny directories each with many tiny files.

Best practice — combine both:
```python
# Repartition to control file count, partitionBy to create prunable directories
df.repartition(N, "dt").write.partitionBy("dt").parquet(path)
```
This writes N files total, distributed across the `dt=` directories, with rows for the same `dt` in the same files. Downstream queries with `WHERE dt = 'x'` prune all other directories.

---

**Q10: What is the Unified Memory Model, and how does execution memory interact with storage memory under pressure?**

The Unified Memory Model (Spark 1.6+) puts execution memory (shuffle, sort, aggregation buffers) and storage memory (cached blocks) in one shared pool: `(heap − 300 MB) × spark.memory.fraction` (default 60% of usable heap).

Within this pool, `spark.memory.storageFraction` (default 0.5) defines the protected zone for storage. Storage blocks in this zone cannot be evicted by execution. Storage blocks above this zone can be evicted by execution if execution runs out of space.

Dynamics:
- Execution can borrow unused storage memory (beyond what storage currently uses).
- If execution needs more and storage is using borrowed space, execution evicts those storage blocks (spills cache to disk or drops them if not serialised).
- Storage cannot evict execution memory. Once execution has claimed memory for a sort buffer, storage cannot reclaim it.

Implication: if you cache a large DataFrame and then run a heavy sort or join, the join's execution memory pressure will evict cached blocks. The next action that touches the cache will recompute from scratch (or read from disk if `MEMORY_AND_DISK` level). This is not an error — it's the designed trade-off. Fix: either increase `spark.executor.memory`, reduce cache size, or use `MEMORY_AND_DISK` so evicted blocks persist to disk rather than being lost.
