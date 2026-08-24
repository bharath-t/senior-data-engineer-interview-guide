# Spark Internals — Hands-On Lab

## Prerequisites

- Docker Desktop running (with at least 4 GB RAM allocated to Docker).
- Ports 8888 and 4040 free on your machine.

## Startup

```bash
cd /Users/bharaththati/ws/claude_projects/interview_checklist/hands_on/spark

# Pull image and start (first pull ~2 GB, takes a few minutes)
docker compose up -d

# Confirm it is running
docker compose ps
```

Open in browser:
- **Jupyter Lab:** http://localhost:8888 — token is `spark`
- **Spark UI:** http://localhost:4040 — appears after the first script starts a SparkSession

## Running the scripts

From Jupyter Lab, open a Terminal (File → New → Terminal) and run:

```bash
cd /home/jovyan/work
python 01_catalyst.py
```

Or open any `.py` file in Jupyter and run it as a notebook cell by pasting the contents.

Each script:
1. Creates its own `SparkSession`.
2. Generates sample data (no external files needed).
3. Runs the relevant operations.
4. Prints a pointer: **"Now open localhost:4040 → [Tab] and look for [X]"**.
5. Pauses so the Spark UI stays alive for inspection (press Enter to exit).

## Script index

| Script | Topic | Key UI tab |
|---|---|---|
| `01_catalyst.py` | Catalyst plans + explain(extended=True) | SQL → query plan |
| `02_dag_stages.py` | Jobs / Stages / Tasks / task timeline | Jobs → Stages → Tasks |
| `03_shuffle.py` | Narrow vs wide + shuffle Exchange nodes | Stages (Shuffle Read/Write) |
| `04_repartition_coalesce.py` | repartition vs coalesce + shuffle.partitions | SQL plan (Exchange node present/absent) |
| `05_skew.py` | Data skew detection + salting + AQE skew-join | Stages → Tasks (duration variance) |
| `06_aqe.py` | AQE partition coalescing + dynamic join switch | SQL (AQEShuffleRead node) |
| `07_broadcast_join.py` | Broadcast vs SortMerge join | SQL (BroadcastHashJoin vs SortMergeJoin) |
| `08_caching.py` | cache/persist storage levels + spill | Storage tab |
| `09_tungsten_codegen.py` | WholeStageCodegen + codegen explain | SQL (lightning bolt boxes) |
| `10_executor_memory.py` | Memory model + GC time | Executors tab |
| `11_parquet_pushdown.py` | Parquet predicate + projection pushdown | SQL → FileScan (PushedFilters, ReadSchema) |
| `12_join_strategies.py` | BHJ / SMJ / SHJ / BNLJ + join hints | SQL (join node name, Exchange count, stage count) |
| `13_partition_pruning_bucketing.py` | Partition pruning, bucketing, small-files fix | SQL → FileScan (PartitionFilters); Stages (task count) |
| `14_python_vs_pandas_udf.py` | Python UDF vs Pandas/Arrow UDF vs built-ins (timed) | SQL (EvalPython vs ArrowEvalPython vs codegen box) |
| `15_small_files_and_filesize.py` | Small-files problem, coalesce/repartition fix, maxPartitionBytes | Stages → Tasks (task count vs data size) |
| `16_structured_streaming.ipynb` | Micro-batches, event-time window + watermark, `foreachBatch` upsert, checkpointing (+ Kafka reference) | Structured Streaming tab (input rate, batch duration, watermark) |
| `17_oom_driver_executor.ipynb` | **Crashes JVMs on purpose**: driver OOM (`.collect()`), executor OOM (skew, real executor JVMs via `local-cluster`), salting fix, YARN-container-kill reading | Executors tab (dead executors); Stages → Tasks (one task failing 4×) |
| `18_query_optimization_drill.ipynb` | Doc-20 diagnostic loop end-to-end: bad query → read plan → 5 fixes one at a time, each re-measured (~16× total) | SQL tab (PartitionFilters, Exchange size, SMJ→BHJ, AQEShuffleRead) |
| `19_dataframe_api_cookbook.ipynb` | **API-recall notebook** (not internals): every DataFrame API you write in a "solve-with-the-DataFrame-API" coding round — create/select/filter/agg/window/join/strings/dates/complex-types/read-write/cache/salting — ends with **8 drilled interview problems** | n/a — recall & coding practice, not UI |

## Shutdown

```bash
docker compose down
```

Data is not persisted between runs (all scripts generate their own data). The scripts folder is mounted as a volume so edits on your Mac are reflected immediately inside the container.

## Scripts 12–18: what each one teaches

### `12_join_strategies.py`
Covers all five Spark join algorithms in one script. Starts with a 2M-row fact table and a 10k-row dimension table. Demonstrates:
- **BroadcastHashJoin** via explicit `F.broadcast()` hint — shows `BroadcastExchange` on the dim side and no `Exchange` on the fact side (zero shuffle of the large table). Stages tab shows 1 stage.
- **SortMergeJoin** with auto-broadcast disabled — shows `Exchange hashpartitioning` on both sides plus `Sort` nodes. Stages tab shows 3 stages and high Shuffle Read/Write bytes.
- **ShuffleHashJoin** via `shuffle_hash` hint — Exchange on both sides but no Sort nodes.
- **BroadcastNestedLoopJoin** on a non-equi range condition — shows O(n×m) risk; used on small tables only.
- SQL `/*+ BROADCAST */` and `/*+ MERGE */` comment hints.

Open `localhost:4040` → SQL tab: click each query and compare the join node name, Exchange count, and stage count.

### `13_partition_pruning_bucketing.py`
Writes 1M rows partitioned by `dt` and `country` to a nested directory structure. Demonstrates:
- **Partition pruning**: a query with `WHERE dt='2024-01-15' AND country='US'` shows `PartitionFilters` in the FileScan node and opens only one directory vs all directories for a full scan.
- **repartition(N, col) vs partitionBy(col)**: explains that `repartition` creates flat co-located files (no directory pruning) while `partitionBy` creates the Hive folder hierarchy (enables pruning).
- **Bucketing**: writes two tables with `bucketBy(8, 'customer_id')` + `saveAsTable`. The join plan shows `SortMergeJoin` without `Exchange` nodes — the shuffle is eliminated because data is pre-distributed into matching buckets.
- **Small-files problem**: writes 200 tiny files, reads them back with `spark.sql.files.maxPartitionBytes` set to several values to show how Spark merges small files into fewer read tasks.

Open `localhost:4040` → SQL tab: FileScan node for PartitionFilters; Stages tab for task count comparison.

### `14_python_vs_pandas_udf.py`
Times three approaches for the same column transformation on a 2M-row dataset:
1. **Built-in**: `F.col('amount') * 1.15 + F.lit(10.0)` — inside WholeStageCodegen box, no JVM-Python boundary.
2. **Python row UDF**: `@F.udf(DoubleType())` — every row crosses the JVM↔Python socket boundary; plan shows `BatchEvalPython` outside the codegen box.
3. **Pandas UDF**: `@F.pandas_udf(DoubleType())` — Arrow batches; plan shows `ArrowEvalPython` outside the codegen box but with far fewer boundary crossings.

Also demonstrates that a Python UDF on a filter column breaks Parquet predicate pushdown: the FileScan node shows `PushedFilters: []` for the UDF filter vs `PushedFilters: [GreaterThan(...)]` for the native filter. Includes a `mapInPandas` example for the "load model once per partition" inference pattern.

Open `localhost:4040` → SQL tab: compare the plan nodes for each query; look for the codegen box (⚡) around the built-in vs the `*EvalPython` nodes for UDFs.

### `15_small_files_and_filesize.py`
Directly demonstrates the small-files problem and its fixes:
- Writes 500k rows with `repartition(200)` — creates 200 tiny Parquet files. Reads them back and shows the high task count in the Stages tab.
- Writes the same data with `coalesce(5)` (no shuffle) and `repartition(5)` (balanced shuffle) — shows the file count reduction and read-time task count drop.
- Sweeps `spark.sql.files.maxPartitionBytes` (32 KB → 256 KB → 4 MB → 128 MB default) and shows how partition count changes for the same tiny-files directory at read time.
- Implements the practical formula: `target_files = ceil(estimated_output_bytes / 128_MB)` to write right-sized files.

Open `localhost:4040` → Stages tab: compare task counts and 'Input Size / Records' per task between the tiny-files read and the coalesced read.

### `16_structured_streaming.ipynb`
The only streaming notebook. Runs end-to-end on the built-in **rate source** — no Kafka broker and no Delta package required, so it works in this container unmodified. Demonstrates:
- A streaming DataFrame (`isStreaming == True`) and the micro-batch model — `recentProgress` prints `batchId` / `numInputRows` / input rate per trigger.
- **Event-time windowed aggregation with a watermark** (`withWatermark` + `F.window`), and prints the current watermark from `lastProgress`.
- **`foreachBatch`** — each micro-batch handed back as an ordinary batch DataFrame to dedup + idempotently upsert (the only way to do MERGE-style upserts and multi-sink writes from a stream).
- **Checkpointing** — runs a file-sink query twice against the same `checkpointLocation` and shows the `offsets/` and `commits/` logs plus that `batchId` continues (does not reset) across restarts.
- A final markdown cell with the **Kafka** source/sink equivalent (`--packages spark-sql-kafka-0-10`, `from_json` parsing, exactly-once notes) — pairs with doc 07 § Structured Streaming.

Open `localhost:4040` → **Structured Streaming** tab *while a query is running* (the `time.sleep` windows) to watch input rate, batch duration, and watermark. Note: streaming queries are stopped within each cell via `query.stop()`, so the UI tab is most useful during the sleeps.

### `17_oom_driver_executor.ipynb`
⚠️ **Crashes JVMs on purpose — run top-to-bottom and restart the kernel at the two 🔴 markers** (driver memory and the master URL can only be set on a fresh JVM). Companion to **doc 07 Topic 17** (the OOM triage loop). All data is generated at runtime (`spark.range`) — nothing is added to the image.
- **Part A — driver OOM:** `spark.driver.memory=1g`, then `.write.parquet()` on 15M rows succeeds (2s) but `.collect()` on the same DataFrame dies with `java.lang.OutOfMemoryError: Java heap space` in the driver. Plus a read-only explainer on the second driver killer: oversized broadcast.
- **Part B — executor OOM with real executor JVMs:** uses `master("local-cluster[2, 1, 1200]")` — 2 separate 1200 MB worker JVMs, so an executor can die while the driver survives (like EMR/k8s, impossible in `local[*]`). A 99%-skewed `collect_list` kills executors (`Lost executor N: Command exited with code 52` — 52 = JVM OOM; task fails 4×, job aborts, Executors tab shows the graveyard). Then the **salting fix** succeeds in the same session on the same data, plus a spill demo contrasting skew vs uniform-too-big.
- **Part C — `Container killed by YARN`:** can't be reproduced locally (no YARN) — a read-and-drill explainer on the overhead/Python-worker OOM, plus a safe demo showing Python workers as separate OS processes (`docker stats spark_lab` while it runs).

Note: `local-cluster` mode needs a writable `$SPARK_HOME/work` — the compose file handles this via `docker/20-worker-dir.sh` (root startup hook). If you see `AccessDeniedException: /usr/local/spark/work`, recreate the container: `docker compose up -d --force-recreate`.

### `18_query_optimization_drill.ipynb`
Hands-on companion to **doc 08** — runs the *measure → dominant cost → one fix → re-measure* loop on a deliberately bad query (12M-row partitioned fact ⋈ 200k dim; ~1 min one-time table build in `/tmp`). The baseline hides five sins; you fix them strictly in read-the-plan order, timing each step:
1. **Partition pruning** — the month filter is on a *derived* column (`substring(ts)`), so `PartitionFilters: []`; a sargable filter on the real partition column reads 1/12 of the data.
2. **Column pruning** — kill `SELECT *`; watch the Exchange data size shrink.
3. **Filter before the join** (with an honesty note on what Catalyst pushes down for you anyway).
4. **Broadcast the filtered dim** — `SortMergeJoin` + 2 `Exchange` → `BroadcastHashJoin`.
5. **AQE** — coalesces the 200 near-empty post-shuffle partitions.

Ends with a timings/speedup table (~16× baseline→final on this data), a plan-diff verification, the 60-second spoken version, and three variations to drill cold (type-mismatch join key, skewed key, unpartitioned table).

### `19_dataframe_api_cookbook.ipynb`
**Different purpose from 01–18:** those teach *internals* (plans, shuffle, memory, UI). This one is a
**DataFrame-API recall + coding notebook** for a *"solve this using the DataFrame API, not SQL"* round —
tiny generated data, output inline, organized by API family so it doubles as a cheat-sheet. Sections:
create DataFrames (tuples/dicts/Rows/StructType/DDL/`range`/pandas), inspect, `select`/`alias`/`withColumn`/
`cast`, `filter` predicates, `when`/`otherwise`/`coalesce`/`na`, distinct/dedup, `orderBy`, `groupBy.agg`
(multi-agg, `countDistinct`, `collect_list/set`, **filtered agg**, `pivot`, `rollup`), **window functions**
(`row_number`/`rank`/`dense_rank`/`lag`/`lead`/running-total frames/`ntile`/top-N-per-group), **joins**
(inner/left/right/full/semi/anti/cross + ambiguous-column disambiguation + `broadcast`), set ops
(`union`/`unionByName`/`subtract`/`intersect`), strings, dates/timestamps, complex types
(`explode`/`posexplode`/arrays/structs/maps/`from_json`), pivot/unpivot, **read/write** (csv/json/parquet,
options, `partitionBy`, `bucketBy`+`saveAsTable`, single-file), `repartition`/`coalesce` (→ nb 04),
`cache`/`persist` (→ nb 08), a **DataFrame-API salting recipe** for skewed joins (→ nb 05/17), UDF-vs-built-in
(→ nb 14), and SQL interop. Closes with **§22 — 8 classic interview problems solved API-only** (2nd-highest
per group, top-N, running total, keep-latest dedup, above-dept-average, filtered count, MoM pivot, anti-join).
No Spark UI needed — this is recall and coding practice, not plan-reading.

## Troubleshooting

| Problem | Fix |
|---|---|
| Port 4040 not reachable | Wait 30s after first `python` script starts, then refresh |
| Jupyter token prompt | Token is `spark` |
| OOM / kernel crash | In Docker Desktop → Settings → Resources → increase Memory to 6 GB |
| `Address already in use: 4040` | Another SparkSession is running; stop previous script first or use port 4041 |
| Notebook 17 "crashed" | That's the assignment — but only at the 💥 cells. Anywhere else, see the row above |
| `AccessDeniedException: /usr/local/spark/work` (notebook 17 Part B) | Old container predates the startup hook — `docker compose up -d --force-recreate` |
