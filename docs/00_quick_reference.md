# 00 — Quick Reference (skim before any interview)

> **How to use:** This is the 10-minute warm-up across the whole set. Each block is the highest-yield facts, numbers, and decision rules for one topic — skim it, and click the heading to open the deep doc when you need detail. If you only read one file before a loop, read this.

---

> ### THE GOLDEN RULE (every round)
> There is no "best." Best changes with the requirement. Always ask: **best for what workload, what scale, what access pattern?** In system design there's no single right answer — the interviewer changes a constraint to see if your *reasoning* holds. Lead with requirements, justify every choice as a trade-off.

---

## Numbers to reason from

| Thing | Value |
|---|---|
| 1 day | 86,400 s (~100k for mental math) |
| Peak QPS rule of thumb | avg × 3 |
| Typical DB row | 100 B – 1 KB |
| API request / JSON event | ~1 KB (700 B is a fine event estimate) |
| Redis throughput | ~100k ops/s per node |
| Postgres writes | ~10k writes/s per node |
| Parquet/Delta compression | 2–5× |
| Right-sized data file | 128 MB – 1 GB |

**Data-volume math (DE sizing):** `DAU × sessions × events × bytes = GB/day → ×30 = TB/mo → ×12 = TB/yr → ÷ (2–5×) compressed`. The number picks compute (pandas/polars < ~1 GB/day; **Spark** beyond), format, partitioning, and whether you need streaming at all. → [17 §3](17_de_system_design_framework.md#3-back-of-the-envelope-for-data-volume), [16 §9](16_swe_system_design.md#9-back-of-envelope-estimation)

---

## Real-world scale anchors (sanity-check your estimate)

> **How to use these — read this first.** These are **order-of-magnitude public figures (~2023–24), not exact and they drift.** Do NOT quote them as memorised facts in an interview — the skill being tested is *deriving* from DAU. Use them two ways: (1) **sanity-check** your own back-of-envelope ("I derived ~1M writes/s for Uber location pings — same order as the anchor, good"), and (2) as **starting DAU** when the interviewer says "design Instagram" and expects you to pick a plausible scale. The right phrasing is *"order of a million writes a second,"* never *"exactly 1.25M."* What actually earns points is naming the **pattern** (last column) and the **ratio** (read:write, peak:avg) — those transfer to any system.

| System | Scale anchor | Throughput anchor | Pattern to name (the transferable bit) |
|---|---|---|---|
| **Instagram / FB feed** | ~2B MAU, ~500M DAU; ~100M media uploads/day | writes ~1–2k media/s avg; **reads ≫ writes (~100:1+)**, billions of feed loads/day | **Read-heavy fan-out.** Write once, read by millions → precompute/cache the feed (fan-out-on-write), CDN the media. Reads dominate the design. |
| **YouTube** | ~2.5B MAU; ~500 hrs uploaded/**minute**; ~1B watch-hours/day | ingest modest (uploads/s low); **egress is Tbps** via CDN; billions of views/day | **Bandwidth-bound, not TPS-bound.** The hard number is bytes-out, not requests. Design = CDN + transcode pipeline, not a big DB. |
| **Netflix** | ~260M subscribers; ~1B+ streaming hrs/week | playback QPS moderate; **data pipeline ~trillion events/day (~PB/day)** into Keystone/Kafka | **Two systems in one:** low-QPS user-facing playback (CDN egress) **+** massive async **event pipeline** (Kafka→Flink→lakehouse). DE round lives in the second. |
| **Uber** | ~130M+ MAU; ~25–30M trips/day | **location pings = ~1M+ writes/s at peak** (millions of drivers × ping/few-s); trips/s modest | **Write firehose + latest-value store.** The repo's own 1.25M-writes/s example *is* this. Raw pings → stream; only latest location in Redis (§ doc 16 example). |
| **Swiggy / Zomato** | India food delivery; ~2–3M orders/day | order writes low (~30–100/s avg) but **very spiky — lunch/dinner peaks 5–10× avg** | **Spiky peak, not high average.** Design for the meal-time surge, not the daily mean. peak = avg×(much more than 3) here — always ask about the peak shape. |
| **Amazon retail** | ~300M+ customers | normal ~hundreds of orders/s; **Prime Day peak**: DynamoDB served **~89M req/s** (2022) | **Event-driven peak + downstream fan-out.** One order → inventory, payment, shipping, recs, analytics. Peak is a planned spike (Prime Day) → pre-scale, queue-buffer. |
| **Card network (Visa)** | global payments | ~a few thousand TPS avg; **~65k TPS peak capacity** (advertised) | **Strong consistency at high TPS.** Can't lose/double a txn → exactly-once, ACID, idempotency keys. Contrast with lossy analytics events. |
| **UPI (India)** | ~500M+ txns/**day** (~15B/mo) | avg ~6k TPS; peak **tens of thousands TPS** | Same as above, India-scale — a good anchor for any "payments/wallet" design in an India loop. |
| **Equity market data (OPRA / exchanges)** | US options/equities feeds | **market-data feed peaks tens of millions of msgs/s** (aggregate); matching engine µs-latency, ~1M+ orders/s | **Ultra-low-latency + firehose ingest.** Market data (quotes) is the huge-TPS read firehose; order entry is lower-rate but µs-critical. Different SLAs on the two paths. |

**Derivation patterns to recognise (this is the actual skill):**
- **Read:write ratio** — social/media is ~100:1 read-heavy (cache + fan-out); payments/orders are write-critical (consistency).
- **Peak:avg** — default rule is ×3, but **spiky domains break it** (Swiggy meal-times, Amazon Prime Day, market open/close) → always ask "what's the peak shape?"
- **TPS-bound vs bandwidth-bound** — YouTube/Netflix egress is bytes/s (CDN), not requests/s. Don't reach for a bigger DB when the constraint is the network.
- **User-facing vs pipeline** — the same company has a low-QPS product path *and* a trillion-events/day analytics pipeline (Netflix, Uber). A **DE** round almost always means the second one → reason in events/day and PB, per [17 §3](17_de_system_design_framework.md#3-back-of-the-envelope-for-data-volume).

> **Verify before you rely on any single number** — these are memory-calibrated anchors, not sourced facts. If you plan to actually say one out loud in a loop, confirm the current figure. → deeper method in [16 §9](16_swe_system_design.md#9-back-of-envelope-estimation).

---

## Data-platform landscape — "what *type* of thing is each?"

The most confused question in DE interviews. Redshift/Snowflake are **databases (warehouses)**; Spark is a **compute framework** (not a DB); Databricks is a **platform** wrapping Spark; Delta/Iceberg/Hudi are **table formats** (metadata over Parquet — not engines).

| System | What it *is* | Workload | Open source | Run locally | Free to practice | Who tunes compute |
|---|---|---|---|---|---|---|
| **Redshift** | Managed MPP columnar **warehouse (a database)** | OLAP | No — AWS proprietary | No | Free trial | Managed MPP; you pick node type + DISTKEY/SORTKEY |
| **Snowflake** | Managed MPP columnar **warehouse (a database)**, cloud-agnostic SaaS | OLAP | No — proprietary SaaS | **No** (can't; SaaS-only) | 30-day trial (~$400 credit) | Fully managed; just pick warehouse T-shirt size |
| **Databricks** | **Platform** around Spark + Delta lakehouse (compute + orchestration + governance + SQL) | OLAP + ML | No (platform); built on OSS Spark/Delta | No (use **Free Edition** in cloud) | **Free Edition** | Managed clusters; far less tuning than raw Spark |
| **Spark** (OSS / EMR) | Distributed compute **framework** — not a database | Batch + stream compute | **Yes** (Apache) | **Yes** | Free (local/Docker) | You tune executors/cores/memory/partitions |
| **Delta / Iceberg / Hudi** | Open **table formats** (metadata + txn log over Parquet) | Storage layer | **Yes** (Apache/LF) | **Yes** | Free (local) | N/A — a format; the engine does compute |

- **Warehouse vs framework:** you *query* a warehouse in SQL and it owns storage + engine; a framework (Spark) is code you run *over* storage you bring (S3). Databricks blurs this by giving you both.
- **Why Snowflake & Databricks get lumped together:** they're the two "modern data platform" rivals **converging from opposite ends** — Snowflake is warehouse-first (closed storage, SQL/BI) adding lake/ML features (Iceberg, Snowpark); Databricks is lakehouse-first (open Delta, Spark/ML) adding SQL Warehouses. Overlapping today, architecturally different underneath.
- **Snowflake ≠ Aurora:** both are "managed serverless SQL," but Aurora is **OLTP** (row-store, transactional); Snowflake is **OLAP MPP columnar**. Opposite workloads.
- **Redshift, mental model:** think "managed MPP where the engine owns distribution/memory" vs Spark where *you* set executors/cores. Not literally Spark under the hood (it's a purpose-built MPP DB), but that managed-vs-DIY axis is the real difference. → [14 AWS](14_aws_refresher.md#redshift), [15 Databricks](15_databricks_platform.md)

---

## [Data Engineering core](01_data_engineering.md)

- **Idempotency:** never blind INSERT/append. Use **partition replace** or **MERGE**. Ask "what if this runs twice?"
- **SCD:** T1 overwrite · **T2 full history** (surrogate key + start/end/active — the usual right answer) · T3 prev+current · T4 audit table.
- **CDC:** Debezium tails WAL → Kafka. Captures **deletes**; doesn't touch the source DB. Use when no `updated_at` or source too busy.
- **Late data:** **watermark** (how late you accept) + **lookback window** (reprocess last N batches). Dedup on natural key (`ROW_NUMBER() … = 1`).
- **Star** (denormalized dims, fewer joins — default for OLAP) vs **snowflake** (normalized).
- **Data contract:** schema/type/nullability agreement; validate at ingestion (Great Expectations / dbt tests), fail loudly.
- **Backfill:** partition by day, parallel batches on a separate cluster, each idempotent (partition replace), checkpoint completed days.

## [SWE System Design](16_swe_system_design.md)

- **CAP:** on partition, choose consistency or availability. Default **eventual**; escalate to **strong** for money/critical state.
- **ACID** (txn: money/inventory/seats) vs **BASE** (scale/availability, NoSQL).
- **Sharding** only when *write* load exceeds one primary (~10k w/s PG). Costs: cross-shard queries, hot shards, rebalancing, no cross-shard ACID. Read replicas first.
- **Caching:** cache-aside (default) vs write-through; TTL = how often data changes; watch cache stampede.
- **Queues:** Kafka (retained/replayable, streaming/CDC) vs SQS (deleted-after-ack, task queues). DLQ after N retries.
- **Rate limit:** token bucket (allows bursts) / sliding window; state in Redis; return 429.
- **Idempotency key** for retried payments; **geo-index** (geohash/Redis GEORADIUS) for nearby; **WebSocket** for frequent push.
- Scaling ladder: vertical → read replicas → cache → connection pool → shard.

## [DE System Design framework](17_de_system_design_framework.md)

**6 steps:** requirements → pipeline design → data modeling → storage/format → data quality/observability → scale/backfills/DataOps.
- **Requirements first** (5 min of questions): functional (who/what/how) + non-functional (latency SLA, volume, availability, retention). Latency SLA decides batch vs streaming.
- **Batch** (~90% of work; cost > latency: Spark+Airflow+Delta) vs **Streaming** (sub-min SLA: Kafka + Flink/Spark SS + Redis).
- **Lambda** = batch + speed paths (two codebases) · **Kappa** = one stream, replay from Kafka offset.
- **Ingestion ladder:** Firehose→S3 (just dump, managed buffer) · SQS+Lambda→S3 (controlled micro-batch; fires on window even for 1 event) · Kafka+SS/Flink (real streaming) · Kinesis DS (only if all-in AWS).
- **Medallion:** Bronze (raw) → Silver (cleaned + dim model) → Gold (aggregates).

## [Lakehouse table formats](11_lakehouse_table_formats.md)

- Open format = **metadata/transaction log over Parquet** → ACID, time travel, schema/partition evolution, data skipping. Plain Parquet has none (concurrent writers corrupt; no MERGE).
- **Delta** (Spark/Databricks; liquid clustering, deletion vectors) · **Iceberg** (multi-engine, **hidden partitioning + partition evolution**) · **Hudi** (record-level index → cheap upserts; **MERGE_ON_READ**; incremental queries — streaming CDC).
- **COW** (rewrite files; fast reads) vs **MOR** (append delta files; fast writes, merge on read + compaction).
- **Layout:** partitioning (date) · bucketing (join key) · **Z-Order**/**liquid clustering** (multi-col skipping) · Iceberg hidden partitioning.
- Pick: Delta = on Databricks · Iceberg = engine-neutral / evolving layout · Hudi = upsert firehose.

## [Spark internals](07_spark_internals.md)

- Catalyst → logical/physical plan; **lazy** until an action; **DAG → stages (split on shuffle) → tasks (1/partition)**.
- **Shuffle** = wide transform = expensive; minimize. **AQE** (coalesce partitions, skew join, dynamic switch).
- Joins: **broadcast** (small side <~10 MB, no shuffle) · sort-merge (large/large) · shuffle-hash. **Skew:** salt or AQE skew join.
- `spark.sql.shuffle.partitions` (default 200 — tune), `maxPartitionBytes` (128 MB read). Small files → coalesce/repartition + OPTIMIZE.
- **Pushdown** (columnar only): predicate + projection. Python UDF breaks pushdown + codegen; prefer built-ins / pandas UDF.
- **Structured Streaming:** micro-batch (1 trigger latency, not sub-sec); **watermark** finalizes windows; **checkpoint + idempotent/transactional sink = exactly-once**; **`foreachBatch`** for MERGE/multi-sink. Kafka source/sink. → [07 §23](07_spark_internals.md#23-topic-21--structured-streaming-interview-coverage)

## [Advanced SQL](03_advanced_sql.md)

Patterns to recognize on sight: window functions (rank/lag/running totals), **gaps-and-islands**, dedup (`ROW_NUMBER`), top-N per group, **anti-join** (NOT EXISTS), **cohort/retention**, recursive CTE (hierarchy), pivot, self-join. Always state partition/order in window functions.

## [AWS](14_aws_refresher.md)

- **S3** (lake) · **Athena** (serverless SQL on S3, ~$5/TB) · **Glue** (catalog free, serverless ETL) · **EMR/EMR Serverless** (Spark) · **Redshift** (MPP) · **Kinesis DS/Firehose** (stream/deliver) · **SQS/SNS/EventBridge** (decouple/fan-out/bus) · **Step Functions/MWAA** (orchestrate) · **Lambda** (15-min cap; 1769 MB = 1 vCPU).
- 💸 **Cheap to try for real** (toy scale = cents): S3, Athena, Glue, Lambda, SQS/SNS, Kinesis/Firehose, DynamoDB, Step Functions. ⚠️ **Bill while idle** (use local labs instead): EMR clusters, Redshift provisioned, Aurora SLv2, MWAA.

## [Airflow](09_airflow_internals.md)

- Scheduler → executor (Local/Celery/Kubernetes) → workers. **Task lifecycle** scheduled→queued→running→success/up_for_retry.
- **XCom** for small data only (not DataFrames). **Deferrable operators** free a worker slot while waiting (triggerer). Idempotent tasks + `catchup`/backfill. MWAA stores conns/vars in Secrets Manager.

## [dbt](10_dbt_deep_dive.md)

- Materializations: view · table · **incremental** (`is_incremental()`, unique_key, predicate) · ephemeral. **Snapshots = SCD2**. Tests (unique/not_null/relationships/accepted_values + custom). `ref()`/`source()` build the DAG; macros for DRY.

## [Python for DE](04_python_for_data_engineers.md)

- **GIL:** threads help **I/O-bound** (API calls), not CPU-bound. CPU-bound → **ProcessPool**; many I/O → **asyncio** (`gather` + `Semaphore`). Generators for streaming large data. Context managers for resources. → demos in `hands_on/python`.

## [Behavioral / STAR](20_behavioral_star.md) · [Resume talking points](21_resume_talking_points.md)

- STAR, 2 min not 4. Competencies: ambiguity, scale, conflict, ownership, mentoring. Have a crisp **"walk me through &lt;project&gt;"** for each project (architecture → scale → trade-offs → follow-ups).

---

## Hands-on labs (run them — evidence sticks)

| Lab | Where | Cost |
|---|---|---|
| Spark internals (16 notebooks, incl. streaming) | `hands_on/spark` | local / free |
| Delta Lake | `hands_on/lakehouse` | local / free |
| Iceberg (Athena + Glue + S3) | `hands_on/aws_iceberg` | AWS, pennies |
| Hudi (Glue job + Athena) | `hands_on/aws_hudi` | AWS, ~$0.02–0.05/run |
| Advanced SQL (Postgres) | `hands_on/sql` | local / free |
| Airflow | `hands_on/airflow` | local / free |
| Python (API + concurrency) | `hands_on/python` | local / free |
