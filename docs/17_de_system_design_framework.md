# 17 — Data Engineering System Design: The Framework

> **How to use this doc:** Read the keyword table for a 60-second warm-up before any DE system design round. Then drill the 6-step framework and the architecture concepts. The two scenarios show the *same vague question* producing different designs. The sample Q&A at the bottom is for mock-interview practice — cover the answer, speak it aloud, then check.

---

> ### THE GOLDEN RULE
> A DE system design question has **no single correct answer**. Ask 10 senior engineers to design the same pipeline and you get 10 valid architectures with different trade-offs on cost, latency, complexity, and failure handling.
> The interviewer is not checking whether you reached an answer. They are checking whether **your reasoning survives a changed constraint** — "what if freshness drops to 10 minutes?", "what if the source becomes unreliable?", "what if volume goes 10x?"
> So: **gather requirements, reason from numbers, and justify every trade-off out loud.**

---

> **Why this doc is separate from [16 SWE System Design](16_swe_system_design.md):** SWE system design (URL shortener, Twitter feed, rate limiters, QPS) tests request/response systems. DE system design tests **how data moves and is shaped** — ingestion, batch vs streaming, modeling, storage formats, data quality, backfills. The SWE prep in 09 is necessary but **not sufficient** for a DE loop. This doc is the DE-specific layer.

---

## Table of Contents

1. [Keywords — Quick Reference](#keywords--quick-reference)
2. [Detailed Definitions + Examples](#detailed-definitions--examples)
   - 1. The 6-Step Framework (the map)
   - 2. Step 1 — Requirements Gathering (Functional + Non-Functional)
   - 3. Back-of-the-Envelope for Data Volume
   - 4. Step 2 — Pipeline Design: Batch vs Streaming
   - 5. Batch Architecture
   - 6. Streaming Architecture
   - 7. Lambda Architecture
   - 8. Kappa Architecture
   - 9. Step 3 — Data Modeling (Medallion + Star + SCD)
   - 10. Step 4 — Storage & File Format
   - 11. Step 5 — Data Quality & Observability
   - 12. Step 6 — Scalability, Backfills & DataOps
3. [Scenarios](#scenarios)
4. [Sample Interview Questions](#sample-interview-questions)

---

## Keywords — Quick Reference

| Keyword | One-line definition |
|---|---|
| **Wide-then-zoom** | How interviewers run the round — start with a broad prompt ("design a pipeline to track user activity"), then drill into 2-3 of the six framework steps |
| **Functional requirement** | *What* the system must do — derived from who the user is, what they need, and how they access it |
| **Non-functional requirement** | *How* the system must behave — latency SLA, volume, availability, retention |
| **Latency SLA** | How fresh the data must be — the single answer that decides batch vs streaming |
| **Back-of-envelope** | Quick volume math (events → bytes → GB/day → TB/month) that drives compute, storage, and architecture choices |
| **Batch** | Scheduled processing where cost matters more than latency — runs ~90% of real pipelines |
| **Streaming** | Continuous low-latency processing for sub-minute SLAs — fraud, real-time features, live dashboards |
| **Orchestration** | The scheduler/DAG engine that sequences a pipeline — Airflow, Prefect, Dagster, Mage |
| **Lambda architecture** | Two parallel paths — a batch layer (accurate, historical) and a speed layer (fresh, noisy) — merged at a serving layer |
| **Kappa architecture** | One streaming path for everything; reprocess history by replaying from Kafka instead of a separate batch system |
| **Speed layer** | The real-time path in Lambda — accurate for *now*, no historical context |
| **Batch layer** | The historical path in Lambda — accurate baseline, but stale by the time it's read |
| **Serving layer** | Where consumers read — combines batch + speed signals (Redis/DynamoDB for low-latency, Delta/warehouse for analytics) |
| **Replay** | Re-running historical events through the streaming pipeline by pointing a new Kafka consumer group at an old offset |
| **Medallion** | Bronze (raw) → Silver (cleaned/modeled) → Gold (aggregated/serving) layering |
| **Bronze layer** | Raw ingested data, as-produced, append-only — the system of record for reprocessing |
| **Silver layer** | Cleaned, deduped, conformed — where the dimensional model (facts + dims) usually lives |
| **Gold layer** | Business-level aggregates and metrics — what dashboards and consumers query |
| **Star schema** | Fact table joined to denormalized dimensions — fewer joins, fast analytics (see [01](01_data_engineering.md)) |
| **File format** | Parquet / Avro / ORC / Delta / Iceberg — decides compression, predicate pushdown, ACID, schema evolution |
| **Parquet** | Columnar file format — great compression + column pruning for OLAP scans |
| **Avro** | Row-based format with embedded schema — good for streaming records and schema evolution |
| **Delta / Iceberg** | Open table formats over Parquet — add ACID, time-travel, schema evolution, and metadata for fast pruning |
| **Partitioning** | Split data by a column (usually date) so queries scan only relevant files |
| **Bucketing** | Hash a high-cardinality key into fixed buckets so joins/aggregations avoid shuffle |
| **Liquid clustering** | Databricks' adaptive alternative to partitioning+Z-order — clusters by chosen keys without rigid directory layout |
| **Compression ratio** | Parquet/Delta typically give 2-5x — turns raw 75 TB/yr into ~15-38 TB on disk |
| **Data quality (DQ)** | Rules/expectations asserting output is healthy and correct (Great Expectations, dbt tests, Deequ) |
| **Observability** | Metrics + logs + traces + freshness/volume monitors that build trust in the pipeline |
| **Idempotency** | Rerunning a unit produces the same correct result — no dupes, no loss (see [01](01_data_engineering.md)) |
| **Backfill** | Reprocessing months of history for a new pipeline/feature — partition by day, parallel, idempotent |
| **DataOps** | CI/CD, testing, and operational practices that keep pipelines reliable and reproducible |

---

## Detailed Definitions + Examples

### 1. The 6-Step Framework (the map)

Every DE system design problem — lakehouse for e-commerce, recommendation pipeline, fraud detection, customer 360 — breaks down with the **same six steps**. Carry this into every interview regardless of company or domain. Cover as many as you can, in order.

| # | Step | The one question it answers |
|---|------|------------------------------|
| 1 | **Requirements gathering** | What are we even building, and how must it behave? (functional + non-functional) |
| 2 | **Pipeline design** | How does data move source → destination? Batch or streaming? Which architecture and orchestrator? |
| 3 | **Data modeling** | What shape is the data? Medallion layers, star/snowflake, fact/dim, which SCD type? |
| 4 | **Storage & file format** | Where does it live and in what format? Parquet/Delta/Iceberg + partitioning/bucketing/clustering? |
| 5 | **Data quality & observability** | How do we know the output is correct and healthy? DQ rules, tests, monitoring, alerting, SLAs |
| 6 | **Scalability, backfills & DataOps** | Can it handle 10x? Reprocess 3 months? Fail gracefully? Is it idempotent? |

**Interviewers use a wide-then-zoom approach.** They open broad — "design a data pipeline that tracks user activity for an e-commerce platform" — then drill into 2-3 of these steps. Your job is to structure the conversation across the six and let them zoom where they want.

> **In interviews:** Say the framework out loud early. "I'll work through requirements, then pipeline design, modeling, storage, data quality, and finally scale and backfills." It signals structure and stops you from jumping to boxes on the whiteboard.

---

### 2. Step 1 — Requirements Gathering (Functional + Non-Functional)

The most underrated step — and the one most candidates skip by rushing to draw Kafka/Spark/Airflow boxes. **Spend the first five minutes asking questions.** Getting this wrong costs you the whole interview, because the same prompt leads to completely different architectures depending on the answers.

There are two kinds of requirements.

**Functional — what must the system do?** Derive it from three questions:

1. **Who is the end user?** A marketing analyst running SQL? An ML team feeding a feature store? A product team watching real-time metrics? This alone decides batch vs streaming — analysts are usually fine with batch; ML/product real-time needs streaming.
2. **What do they actually need?** Aggregated metrics? Raw events? Historical snapshots?
3. **How do they access it?** SQL directly? A BI tool (Tableau/Power BI)? REST APIs?

> *Worked example — marketing funnel.* The marketing team wants to understand how users move through the purchase funnel: `Home → Search → View → Add-to-Cart → Purchase`. They want drop-off at each stage (e.g. 100k → 60k → 30k → 10k → 4k), sliced by dimensions like **user type** (new vs returning, free vs paid) and **device** (desktop 2% vs mobile 6% conversion — maybe checkout is broken on one). **Functional requirement:** *funnel metrics at daily granularity, segmented by user-type and device, accessed in Tableau.*

**Non-functional — how must the system behave?** Always touch these four:

| Area | The question | Impact |
|---|---|---|
| **Latency SLA** | Fresh within a minute, or is an hour fine? | 1 hr+ → **batch**. <1 min → **streaming** (more cost, complexity, ops) |
| **Volume** | GB, TB, or PB per day? | 1 GB → single-node (pandas/polars). TB/PB → **Spark** + storage optimization |
| **Availability** | How much downtime is tolerable? | Drives redundancy, deployment strategy, failover |
| **Retention** | Keep forever, or archive after 90 days? | Drives storage cost and tiering (hot → cold/archive) |

**The same vague prompt, two answers.** "Design a pipeline to track user activity on an e-commerce platform":
- *Marketing team, daily Tableau reports, 1-hour SLA okay* → **batch**: Spark + Airflow + Delta + facts/dims.
- *ML team serving real-time recommendations, sub-second SLA* → **streaming**: Kafka + Flink/Spark Structured Streaming + Delta + online feature store.

Same question. The requirements *are* the answer.

> **In interviews:** Drive the numbers back and forth with the interviewer ("does 5M DAU sound right?"). Make it a design conversation, not a monologue.

---

### 3. Back-of-the-Envelope for Data Volume

Once requirements are gathered, do quick volume math. This is the DE analogue of QPS estimation in [16](16_swe_system_design.md#9-back-of-envelope-estimation) — but you reason in **events → bytes → GB/day → TB/month**, not requests/second. Most candidates skip it; doing it signals you think in numbers, and the numbers drive the design.

> **Anchor your event/day guess** against the real-world scale table in [00 §Real-world scale anchors](00_quick_reference.md#real-world-scale-anchors-sanity-check-your-estimate). Note the DE-specific row: the same company has a low-QPS *product* path and a **trillion-events/day pipeline** (Netflix Keystone, Uber Kafka) — a DE round is almost always the second one, so reason in events/day and PB.

**Worked example — marketing batch pipeline:**

```
Users & events
  5,000,000 DAU
  x 2 sessions/user/day
  x 30 events/session            = 300,000,000 events/day

Size per event (one JSON: user_id, session_id, event_type, timestamp, page_url ...)
  ~700 bytes (assume 500 B – 1 KB)

Daily volume
  300M x 700 B                    = 210 GB/day
  x 30                            = 6.3 TB/month
  x 12                            = ~75 TB/year (raw, in Bronze)

After Parquet/Delta compression (2-5x)
  ~15-38 TB/year on disk
```

**Four decisions fall straight out of this math:**

| Decision | Why |
|---|---|
| **Compute = Spark** (not pandas/polars) | 210 GB/day is distributed-processing territory |
| **Format = Parquet/Delta** | 2-5x compression turns 75 TB → 15-38 TB; columnar pruning for funnel scans |
| **Partition by `event_date` (`yyyy/mm/dd`)** | Hourly jobs scan only the day they need, not the whole table |
| **Orchestration = Airflow, no streaming infra** | 1-hour SLA → scheduled Spark job; rule out Kafka/Flink entirely |

> **In interviews:** This is leverage. "At 210 GB/day a single-node tool won't cut it, so Spark; at hourly freshness I don't need streaming, so a scheduled Airflow DAG." You've justified compute, format, partitioning, and ruled out a whole category of infrastructure — in 90 seconds.

---

### 4. Step 2 — Pipeline Design: Batch vs Streaming

Every interviewer asks some version of "how does data move from source A to destination B?" The first fork is **batch or streaming**.

| | **Batch** | **Streaming** |
|---|---|---|
| Use when | Cost > latency; hourly/daily freshness is fine | Latency is king; sub-minute SLA |
| Examples | Daily sales reports, analytics, ML training sets | Fraud detection, real-time features, live dashboards |
| Stack | Spark + Airflow/Prefect/Dagster + Delta | Kafka + Flink / Spark Structured Streaming + Redis/Dynamo + Delta |
| Share of real workloads | ~90% | The rest — use only when the SLA forces it |

The mode decided, also state: **architecture** (batch, streaming, Lambda, or Kappa) and **orchestrator** (Airflow is the default; Prefect/Dagster/Mage are alternatives).

> **In interviews:** Default to batch and make streaming *earn* its place. "An hourly SLA means batch — streaming would add Kafka, Flink, more failure modes, and cost for no business benefit." Choosing streaming when batch suffices is a classic over-engineering red flag.

---

### 5. Batch Architecture

The workhorse. Pattern:

```
Source (Postgres / app DB)
   │  extract
   ▼
Object store (S3 / ADLS)
   ├── Bronze   raw, as-ingested
   ├── Silver   cleaned + transformed   ← Spark job
   └── Gold     aggregated metrics      ← Spark job
   │
   ▼
Serving (Tableau / warehouse)
```

> *Worked example.* An e-commerce company needs a daily sales report. An **Airflow DAG fires at 2 a.m.**, pulls from Postgres, lands raw rows in **Bronze**. A **Spark job** cleans/transforms into **Silver**. Another job aggregates by product/region into **Gold**. By 6 a.m. the data is ready and a **Tableau** dashboard refreshes. Nothing fancy — it powers most dashboards you use daily.

---

### 6. Streaming Architecture

Used when waiting until 2 a.m. isn't an option — latency takes precedence over cost. Pattern:

```
Source (app / website / txn DB)
   │  every click / txn / status change
   ▼
Kafka   ← buffer; decouples producers from consumers; retains for days/weeks
   │
   ▼
Stream processor (Spark Structured Streaming / Flink)
   │  enrich (lookup joins) + filter
   ├──► Serving layer (Redis / DynamoDB / Cassandra)   ← low-latency reads
   └──► Delta Lake                                       ← historical analytics
```

**Why Kafka in the middle:** it absorbs spikes and lets consumers read at their own pace via **offsets**. Events are retained, so a crashed consumer resumes where it left off (see message-queue detail in [16](16_swe_system_design.md#8-message-queues)).

> **Senior differentiator — name the wire format.** Don't just say "events go to Kafka" — say **what's on the wire**: schema'd binary (**Avro/Protobuf** + a schema registry) over JSON, because at billions of events/day text parsing is a real tax and the schema gives you contract + evolution. Same principle inside Spark (**Arrow** for JVM↔Python) and for bulk extracts (**Arrow Flight** over JDBC). Full framing: [16 §16 Serialization & the Boundary Tax](16_swe_system_design.md#16-serialization--the-boundary-tax). Mocks skip this; naming it reads as senior.

> *Worked example.* A ride-sharing app shows drivers their earnings in real time. Ride completes → `ride_completed` event (fare, surge, driver_id) pushed to **Kafka**. **Spark Structured Streaming** consumes it, enriches with driver metadata from a lookup table, computes the running total, and writes earnings to **Redis**. The driver app reads Redis and shows updated earnings within seconds.

**Choosing an ingestion pattern (AWS lens).** "How do you get the events in?" deserves a deliberate answer, not just "Kafka." There's a ladder from cheap-and-managed to full real-time:

| Pattern | Use when | Key behavior / gotcha |
|---|---|---|
| **SQS + Lambda → S3** | Near-real-time micro-batch ingest where you want control over *when* the consumer fires | You configure the Lambda event-source-mapping **batch size**, payload size, and **batch window**. But worst case: if only a single event arrives, Lambda still gets triggered once the window elapses (window max **5 min**). You manage the batching trade-off. SQS FIFO caps ~**3,000 TPS** with batching (Standard SQS is effectively unlimited) |
| **Kinesis Firehose → S3** | You just want to read data as fast as possible and dump it to S3 with the least effort | Fully managed **internal buffer** (flush by size or time interval) — you don't hand-manage sizing the way you do with SQS + Lambda. Minimal/no transform; near-zero ops |
| **Kafka + Spark Structured Streaming / Flink → Redis / DynamoDB** | True low-latency streaming with real processing (enrichment, joins, windowed aggregation) | Open source, usually **cheaper at high scale**, and supports **infinite retention** |
| **Kinesis Data Streams** (in place of Kafka) | Same role as Kafka, but **only if you're heavily invested in AWS** | Managed, less ops — but retention caps at **365 days** (not infinite) and is typically pricier than Kafka at high scale |

> **In interviews:** Frame it as a ladder. "If they just need raw events landed in S3, Firehose — it buffers internally, near-zero ops. If I need controlled micro-batches with light transform, SQS + Lambda, accepting that Lambda still fires on the batch window even for a single event. For real streaming with enrichment, Kafka + Structured Streaming or Flink into Redis. I'd reach for Kinesis Data Streams over Kafka only if the shop is all-in on AWS — Kafka is cheaper at high scale and supports infinite retention."

---

### 7. Lambda Architecture

Use when you need **both** historical/batch accuracy **and** real-time freshness in the same system. Two parallel paths feed a serving layer.

```
                    ┌───────────────────────────┐
                    │   Batch layer (historical) │ ─┐
   Source ──► Kafka │                            │  ├─► Serving layer ──► Consumer
   (events)         │   Speed layer (real-time)  │ ─┘   (batch + speed
                    └───────────────────────────┘        signals merged)
```

> *Worked example — Uber / ride-hailing (real and asked).* You tap **request a ride**; the event goes to a managed stream (e.g. MSK / Kafka). **Two independent consumer groups** read the same event:
>
> **Speed layer (Flink):** reads the request in milliseconds. Drivers are also pinging their locations into the same stream. Flink runs the matching + surge calculation for your area and writes two results to **ElastiCache** — fare details and driver ETA ("₹330, driver X arrives in 4 min"). All within seconds.
>
> **Batch layer (Firehose → S3 → EMR):** Firehose buffers the same events and flushes raw to **S3** — it does no processing, and has *no idea what Flink is doing*, so if Flink goes down for a deploy, history keeps landing uninterrupted. Nightly **Airflow** triggers **EMR/Spark** through Bronze → Silver → Gold to compute things real-time data can't: "which pickup zones peak Friday 6-9 p.m.", "which routes have 3x cancellation", "where to pre-position drivers before a match ends."
>
> **Serving layer merges both.** Surge estimate = speed layer ("47 requests, 12 drivers in Bandra → 1.8x *right now*") + batch layer ("Friday evenings here historically average 2.1x"). Real-time is accurate-but-noisy; batch is accurate-but-stale; together they give a grounded current view.

**Trade-off:** two codebases and two systems to maintain (batch logic + streaming logic) — that's the pain Kappa tries to remove.

---

### 8. Kappa Architecture

Kappa asks: *why maintain two systems?* Use **one streaming path for everything**. The key difference from Lambda: **Kafka becomes your storage**, not just a buffer — configure long retention (days/weeks/months) so it is both ingestion layer and historical store.

```
Source ──► Kafka (retains 30 days) ──► Stream processor ──► Serving (Redis / Dynamo)
                  │
                  └── reprocess history? spin up a NEW consumer group at an old offset and REPLAY
```

**Reprocessing with new logic — the Kappa move:** in Lambda you'd run a separate batch job. In Kappa you create a **new consumer group**, point it at the offset from N days ago, and **replay** those events through a parallel processor as if they were happening live. When the replay catches up to the present, **swap the output** — the old stream goes inactive, the new one goes live.

**Lambda vs Kappa:**

| | Lambda | Kappa |
|---|---|---|
| Paths | Two (batch + speed) | One (streaming) |
| Codebases | Two — risk of logic drift | One |
| History store | Data lake (S3/Delta) | Kafka (long retention) |
| Reprocess | Separate batch job | Replay from Kafka offset |
| Ops complexity | Higher | Lower |
| Best when | Heavy historical aggregations differ from real-time logic | Logic is the same for live and historical |

> **In interviews:** Name the trade-off explicitly. Kappa is simpler to operate but assumes everything can be expressed as a stream and that Kafka retention (cost) is acceptable. Lambda is more complex but lets the batch layer do heavy historical aggregations independently.

---

### 9. Step 3 — Data Modeling (Medallion + Star + SCD)

How is the data shaped? Two layers of decision:

**Medallion layering** (lakehouse standard):

| Layer | Contents | Typical use |
|---|---|---|
| **Bronze** | Raw, as-ingested, append-only | System of record; source for reprocessing/backfill |
| **Silver** | Cleaned, deduped, conformed — **the dimensional model usually lives here** (facts + dims) | Business-ready, queryable |
| **Gold** | Aggregated metrics, pre-joined marts | What dashboards/consumers read |

**Dimensional model:** star vs snowflake; where facts and dims live (Silver, usually); and **SCD type** (1 overwrite / 2 full history / 3 prev+current) per dimension based on whether history matters.

> This step reuses the core vocabulary from [01 — Data Engineering](01_data_engineering.md): star/snowflake schemas (§7, §9), SCD types (§5), and surrogate keys. Don't re-derive it here — say "I'd model facts and conformed dimensions in Silver, Type 2 SCD on attributes that need history, and build Gold aggregates on top," and reference the specifics if the interviewer zooms in.

> **In interviews:** Tie modeling back to the consumer from Step 1. The marketing funnel needs an `event` fact + `dim_user` (Type 2 for new/returning history) + `dim_device`, then a Gold `funnel_daily` aggregate.

---

### 10. Step 4 — Storage & File Format

Where the data lives and in what format — a major **cost** lever.

**File / table format:**

| Format | Kind | Use it when |
|---|---|---|
| **Parquet** | Columnar file | Default analytics format — compression + column pruning + predicate pushdown |
| **Avro** | Row, schema embedded | Streaming records, schema-evolution-heavy producers |
| **ORC** | Columnar file | Hive ecosystem (Parquet-equivalent) |
| **Delta / Iceberg** | Open table formats over Parquet | Need ACID writes, time-travel, schema evolution, fast metadata pruning — the lakehouse default |

> **Why plain Parquet isn't enough — no ACID guarantees.** A bare Parquet "table" is just a directory of files; there's no transaction log coordinating writers. If **two Spark jobs write to the same partition of the same table concurrently**, one can overwrite the other's files (or you get partial/duplicated data and silent corruption) — the writes aren't isolated or atomic. **Delta / Iceberg fix this** with a transaction log: writers commit atomically, concurrent writes are serialized (optimistic concurrency control — a conflicting commit fails and retries rather than clobbering data), and readers always see a consistent snapshot. This is the single biggest reason to choose an open *table* format over raw Parquet *files* once more than one job can touch the same table.

**Storage optimization strategy** (so queries don't scan everything):

| Technique | What it does | Best for |
|---|---|---|
| **Partitioning** | Physically splits files by a column (usually `event_date`) | Time-range filters — the first thing to reach for |
| **Bucketing** | Hashes a high-cardinality key into N fixed buckets | Repeated joins/aggregations on that key — avoids shuffle |
| **Liquid clustering** (Databricks) | Adaptive multi-key clustering without rigid directory layout | When partition cardinality is awkward or access patterns change |

> *Worked example.* The 210 GB/day funnel events → **Delta**, **partitioned by `event_date`** so hourly jobs scan one day's files. At 2-5x compression, a year fits in ~15-38 TB on S3 — very manageable. (Beware too-fine partitions → the small-files problem; see Spark hands-on `15_small_files_and_filesize`.)

> **In interviews:** Connect format and partitioning back to the back-of-envelope number. The volume justifies columnar + compression; the access pattern (date-range funnel queries) justifies partitioning by date.

---

### 11. Step 5 — Data Quality & Observability

How do you *know* the output is correct and healthy? This is what builds trust in the pipeline.

**Data quality — assert correctness with rules/expectations:**
- Row-count and volume bounds ("daily events between 200M and 400M — alert outside")
- Null/uniqueness/type checks on keys (`event_id` non-null + unique; `event_type` in an allowed set)
- Referential checks (every `user_id` in the fact exists in `dim_user`)
- Tools: **Great Expectations**, **dbt tests**, **Deequ**. Validate at ingestion and fail loudly — see data contracts in [01](01_data_engineering.md#10-data-contracts).

**Observability — the operational layer:**
- **Freshness/SLA monitors** ("Gold updated within 1 hour of source")
- **Pipeline metrics**: run duration, rows in/out per stage, Kafka **consumer lag**
- **Alerting**: route failures to a **DLQ** + page on-call; alarm on freshness, volume anomalies, error rate
- **Lineage**: which sources feed which tables (OpenLineage / dbt docs)

> **In interviews:** Proactively add one sentence after your design: "I'd add DQ checks at ingestion (counts, nulls, uniqueness via Great Expectations), freshness SLAs, consumer-lag alerts, and route failed records to a DLQ with an alert." It signals production maturity, same as the observability tip in [16](16_swe_system_design.md#11-observability).

---

### 12. Step 6 — Scalability, Backfills & DataOps

The "what happens when reality hits" step.

- **Scale to 10x:** does the design hold at 2 PB? Distributed compute (Spark), partition/bucket strategy, and autoscaling matter here. Streaming: more Kafka partitions + processor parallelism.
- **Graceful failure:** retries with backoff, DLQs, checkpointing so a mid-run crash resumes rather than restarts.
- **Backfills:** reprocess 3 months of history by partitioning per day, running in parallel batches on a separate cluster, each unit idempotent (partition replace). Full detail in [01 — Backfilling](01_data_engineering.md#11-backfilling).
- **Idempotency:** rerunning a unit gives the same result — partition replace or MERGE, never blind append (see [01 §4](01_data_engineering.md#4-idempotency)).
- **DataOps:** version-controlled pipelines, CI on transformations (dbt tests in CI), reproducible environments, blue/green or staged deploys.

> **In interviews:** When they change a constraint — "now reprocess 3 months with corrected logic" — reach for **idempotency + partitioned parallel backfill** (Lambda/batch) or **replay from offset** (Kappa). Naming the right mechanism for the architecture you chose is what closes the round.

---

## Scenarios

### Scenario 1: Track User Activity on an E-commerce Platform

The classic vague prompt. The whole point: **requirements split it into two different systems.**

**Path A — Marketing team (batch):**
- *Requirements:* funnel metrics at daily granularity, segmented by user-type/device, in Tableau; 1-hour SLA acceptable
- *Back-of-envelope:* 5M DAU × 2 sessions × 30 events = 300M events/day × 700 B = 210 GB/day, 6.3 TB/month → Spark, not pandas
- *Pipeline:* scheduled Airflow DAG → Spark → Bronze/Silver/Gold; **no streaming infra**
- *Modeling:* `event` fact + `dim_user` (Type 2) + `dim_device` in Silver; `funnel_daily` aggregate in Gold
- *Storage:* Delta, partitioned by `event_date`; 2-5x compression → ~15-38 TB/yr
- *DQ/obs:* daily volume bounds, null/unique on `event_id`, freshness SLA, DLQ + alert
- *Scale/backfill:* historical funnel = per-day partitioned parallel backfill, idempotent partition replace

**Path B — ML team, real-time recommendations (streaming):**
- *Requirements:* every user action in the feature store within seconds (Uber Eats trending, DoorDash re-ranking on 30-second-old browsing)
- *Pipeline:* events → Kafka → Spark Structured Streaming / Flink → online feature store (Redis/Dynamo) + Delta for history
- *Modeling:* point-in-time-correct features; same actions, different serving shape
- *Architecture:* consider **Lambda** if historical aggregates differ from real-time, or **Kappa** if one streaming logic suffices
- *DQ/obs:* consumer-lag alerts, feature freshness, schema validation on the stream

> Same prompt → two architectures. **The requirements are the answer.**

---

### Scenario 2: Real-Time + Historical Demand (Uber / DoorDash — Lambda)

Design a system that powers both live ride-matching/surge **and** historical demand analytics.

- *Requirements:* live surge + ETA (sub-second, speed layer) **and** historical demand patterns for driver positioning (batch layer)
- *Ingestion:* ride requests + driver location pings → Kafka/MSK; **two consumer groups** read the same events
- *Speed layer:* Flink reads in ms, runs matching + surge, writes fare/driver to ElastiCache; serves "1.8x right now"
- *Batch layer:* Firehose buffers raw events to S3 (independent of Flink); nightly Airflow → EMR/Spark Bronze→Silver→Gold computes "Friday 6-9 p.m. zones average 2.1x"
- *Serving layer:* merges both — speed for *now-accuracy*, batch for *historical grounding*
- *Decoupling:* Firehose has no dependency on Flink — a Flink deploy never interrupts history capture
- *Trade-off:* Lambda = two codebases; Kappa would unify them via replay if the logic were identical
- *Scale/backfill:* reprocess corrected metrics via partitioned parallel backfill on the batch side; replay from Kafka offset on the speed side

---

## Sample Interview Questions

### Q1. The interviewer says "design a data pipeline to track user activity on an e-commerce platform." What do you do first?

I don't draw boxes. I spend the first few minutes on **requirements**. Functional: who is the consumer (marketing analyst vs ML team vs product), what do they need (aggregates vs raw events vs snapshots), how do they access it (SQL/Tableau/API). Non-functional: latency SLA, volume, availability, retention. The reason is that this exact prompt yields two completely different systems — a 1-hour-SLA marketing dashboard is a batch pipeline (Spark + Airflow + Delta), while a sub-second ML feature store is streaming (Kafka + Flink + Redis). I'll lock the requirements, do a quick back-of-envelope on volume, *then* design. Jumping to architecture before this is the most common way to fail the round.

---

### Q2. Walk me through a back-of-envelope estimate and what it changes.

Take 5M DAU × 2 sessions × 30 events = 300M events/day. At ~700 bytes per JSON event that's 210 GB/day, 6.3 TB/month, ~75 TB/year raw in Bronze; with Parquet/Delta compression (2-5x), ~15-38 TB on disk. That single calculation makes four decisions: (1) compute is **Spark**, not pandas/polars — 210 GB/day is distributed territory; (2) format is **Parquet/Delta** for compression and column pruning; (3) **partition by event_date** so hourly jobs scan one day; (4) with an hourly SLA I **rule out streaming entirely** — a scheduled Airflow DAG is enough. Reasoning from numbers, not gut feel, is what separates a senior answer.

---

### Q3. When do you choose streaming over batch?

Default to batch — it runs ~90% of real pipelines and wins whenever cost matters more than latency (hourly/daily analytics). Choose streaming only when the **business SLA forces sub-minute freshness**: fraud scoring before the next transaction, real-time ML features, live operational dashboards. Streaming costs you Kafka, Flink/Structured Streaming, a serving store, and a lot more failure modes and ops overhead. So I make streaming earn its place — if the consumer is fine with an hour, building a streaming system is over-engineering.

---

### Q4. Explain Lambda vs Kappa and when you'd pick each.

**Lambda** runs two parallel paths: a batch layer (accurate, historical, heavy aggregations) and a speed layer (fresh, real-time), merged at a serving layer. The cost is two codebases that can drift. **Kappa** uses one streaming path for everything and makes Kafka the historical store via long retention; you reprocess by spinning up a new consumer group at an old offset and replaying. I pick **Kappa** when the real-time and historical logic are the same — simpler to operate. I pick **Lambda** when the batch layer needs heavy historical aggregations that differ from the real-time computation, like Uber computing "Friday 6-9 p.m. surge averages" nightly in Spark while Flink computes live surge in milliseconds.

---

### Q5. In a Lambda design, how do you reprocess historical data with corrected logic? And in Kappa?

In **Lambda** the batch layer already owns history, so I run a **partitioned parallel backfill**: one job per day on a separate cluster, each doing an idempotent partition replace, tracked by a checkpoint so I can resume from the last failed day. In **Kappa** there's no separate batch system — I create a **new consumer group**, point it at the offset from N days ago, and **replay** those events through a parallel processor with the new logic. When the replay catches up to the present, I swap the output: the old stream goes inactive, the corrected one goes live. The mechanism follows from the architecture you chose.

---

### Q6. Why partition by date, and what's the failure mode of over-partitioning?

Partitioning by `event_date` means a query or hourly job filtered to one day reads only that day's files instead of scanning the whole table — huge I/O savings on time-range queries, which is the dominant access pattern for funnel/analytics. The failure mode is **over-partitioning**: partition by date *and* hour *and* country and you get millions of tiny files, which wrecks read performance because the engine spends all its time opening files and reading metadata (the small-files problem). The fix is coarser partitions plus compaction, or **bucketing** for high-cardinality join keys, or **liquid clustering** on Databricks where rigid date partitioning is awkward.

---

### Q7. The marketing team now wants the funnel refreshed every 10 minutes instead of daily. How does your design change?

First I'd push back on whether 10 minutes is a real business need or a nice-to-have, because it changes the cost profile. If it's real: daily batch no longer fits, but I likely still don't need full streaming. I'd move to **micro-batch** — a Spark Structured Streaming job in micro-batch mode or a 10-minute Airflow schedule reading incrementally with a lookback window for late events. The Gold funnel aggregate gets recomputed incrementally per partition. If they later push to sub-second, *then* I go full streaming with Kafka + Flink and an online store. The point is to match the architecture to the SLA, not jump to streaming the moment latency tightens.

---

### Q8. A source becomes unreliable and starts sending duplicate and late events. How do you keep the output correct?

Two problems, two mechanisms — both in [01](01_data_engineering.md). For **duplicates**: define the natural key (`event_id`, or `user_id + event_type + timestamp`) and dedup before writing — `dropDuplicates` in Spark or `ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY received_at) = 1`. For **late data**: set a **watermark** (accept events up to N hours late, route older ones to a corrections table) plus a **lookback window** that reprocesses the last 2-3 batches. I'd back this with **DQ checks** — volume bounds and uniqueness assertions at ingestion that fail loudly — and make the write **idempotent** via partition replace so reruns after a fix don't compound the problem.

---

### Q9. How do you build trust in this pipeline — what would you add for data quality and observability?

Data quality at ingestion: row-count/volume bounds (alert if daily events fall outside 200-400M), null and uniqueness checks on `event_id`, allowed-value checks on `event_type`, and referential checks against dimensions — enforced with Great Expectations or dbt tests, failing loudly before bad data propagates. Observability on top: freshness SLA monitors (Gold within 1 hour of source), per-stage row counts and run durations, Kafka consumer-lag alerts on the streaming path, lineage so I know what feeds what, and failed records routed to a DLQ with an on-call alert. One or two sentences of this in an interview signals you've run pipelines in production, not just designed them on paper.

---

### Q10. What makes a DE system design round different from a SWE one, and how do you adapt?

SWE rounds (URL shortener, Twitter feed) test request/response systems — you reason in QPS, latency, caching, sharding, CAP. DE rounds test **how data moves and is shaped** — ingestion patterns, batch vs streaming, modeling, file formats, data quality, backfills — and you reason in **events and bytes per day**, not requests per second. The biggest adaptation is that there's no single right answer: the interviewer changes a constraint (freshness, volume, source reliability) to see if your reasoning holds. So I lead with requirements, justify every choice as a trade-off against cost/latency/complexity, and structure the whole conversation around the six-step framework — requirements, pipeline, modeling, storage, data quality, scale/backfills.
