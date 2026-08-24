# 01 — Data Engineering: Core Concepts

> **How to use this doc:** Read the keyword table for a 60-second warm-up before any interview. Then drill the numbered concepts + scenarios. The sample Q&A at the bottom is for mock-interview practice — cover the answer, try to speak it aloud, then check.

---

> ### THE GOLDEN RULE
> There is no "best." Best changes when the requirement changes.
> Always ask: **best for what workload, what scale, what access pattern?**

---

## Table of Contents

1. [Keywords — Quick Reference](#keywords--quick-reference)
2. [Detailed Definitions + Examples](#detailed-definitions--examples)
   - 1. Scale / Cardinality
   - 2. Read vs Write Pattern
   - 3. Freshness / Latency
   - 4. Idempotency
   - 5. History / SCD
   - 6. Late Data / Deduplication
   - 7. Storage Tradeoff
   - 8. CDC
   - 9. Normalization vs Denormalization
   - 10. Data Contracts
   - 11. Backfilling
3. [Scenarios](#scenarios)
4. [Sample Interview Questions](#sample-interview-questions)

---

## Keywords — Quick Reference

| Keyword | One-line definition |
|---|---|
| **Scale / Cardinality** | How many rows; how many distinct values in a column — shapes every partitioning, indexing, and join decision |
| **OLTP** | Online Transaction Processing — many small writes/reads, row store, normalized schema |
| **OLAP** | Online Analytical Processing — few large scans across many rows, columnar store, denormalized schema |
| **Idempotency** | Running the same pipeline N times produces the same correct result — no duplicates, no data loss |
| **Partition replace** | Overwrite an entire partition atomically — the simplest way to achieve idempotency in a batch pipeline |
| **SCD Type 1** | Overwrite dimension row in place — no history kept |
| **SCD Type 2** | Keep old row, insert new row — full history, surrogate key links fact rows to the correct version |
| **SCD Type 3** | Store current + previous value in same row — simple but loses older history |
| **SCD Type 4** | Current state in main table; all changes in a separate audit table |
| **Surrogate key (sk)** | System-generated integer that uniquely identifies one version of a dimension row |
| **Watermark** | How late you'll accept event data — events older than the watermark are dropped or routed to a corrections table |
| **Lookback window** | Reprocess the last N batches to catch late-arriving records without full reprocessing |
| **Deduplication** | Remove duplicate records before writing — define the natural key (e.g. `event_id` or `user_id + event_type + timestamp`) |
| **Row store** | Stores full rows contiguously on disk — fast for OLTP single-row reads/writes (Postgres, MySQL) |
| **Columnar store** | Stores each column contiguously — fast for OLAP scans that touch only a few columns (Parquet, Redshift) |
| **Star schema** | Fact table joins to denormalized dimension tables — fewer joins, faster analytics |
| **Snowflake schema** | Dimension tables are further normalized — less storage, more joins |
| **CDC** | Change Data Capture — reads the DB transaction log to capture every insert/update/delete without querying the source DB |
| **WAL** | Write-Ahead Log — Postgres's transaction log; Debezium tails this for CDC |
| **Debezium** | Open-source CDC tool that tails Postgres/MySQL WAL and publishes changes to Kafka |
| **Data contract** | Formal schema + type + nullability agreement between producer and consumer teams |
| **Great Expectations** | Python library for data quality validation — used to enforce data contracts at ingestion |
| **Backfilling** | Reprocessing historical data at scale for a new pipeline or feature — partition by day, run in parallel, make each unit idempotent |
| **Feature store** | Pre-joined, pre-aggregated denormalized table serving ML model inference — optimized for high-frequency reads with no joins |

---

## Detailed Definitions + Examples

### 1. Scale / Cardinality

How many rows does the table have? How many distinct values does a column have? This shapes every decision — indexing, partitioning, join strategy, storage format.

**Low cardinality:** A `gender` column has 2 distinct values across 1B rows. Indexing it is useless — index pages scatter reads across the entire cluster. Sequential scan wins.

**High cardinality:** A `user_id` column with 100M distinct values. Index it — B-tree lookup is O(log n) and touches very few pages.

**Scale:** 500B rows total, 50M added per day. Partition on a time column + columnar storage so the engine only reads what the query needs.

> **In interviews:** State scale numbers early and explicitly. "This table has 500B rows, 50M added per day" frames every design decision that follows.

---

### 2. Read vs Write Pattern

Is the system doing more reads or writes? The answer changes storage format, schema design, and indexing strategy entirely.

**OLTP:** Banking transaction table. Thousands of writes/second, one row at a time. Row store, normalized schema, indexes on `account_id` and `transaction_id`.

**OLAP:** Revenue dashboard querying 2 years of data, only touching 3-4 columns. Columnar store, partitioned on `date`, denormalized star schema. Indexes are useless here.

**The trap:** Don't design an OLAP system with OLTP assumptions (over-indexed row store) or vice versa. Always ask which pattern dominates.

---

### 3. Freshness / Latency

How old can the data be before someone's decision or system breaks?

**Batch:** Executive revenue dashboard. Runs once a day. 24-hour-old data is fine. Nightly Spark job, partition replace. Simple, cheap, reliable.

**Near-real-time:** Fraud detection. A transaction needs to be scored before the next one arrives. CDC + Kafka + Spark Streaming. Higher cost but business demands it.

**The trap:** Don't build a streaming pipeline when batch is fine. Streaming adds complexity, failure modes, and cost.

---

### 4. Idempotency

Can you rerun the same pipeline multiple times and always get the same correct result — no duplicates, no data loss? Pipelines fail. Jobs get restarted. Design for safe reruns.

**Example 1 — plain INSERT (not idempotent):** Hourly job reads new orders and INSERTs them. Job crashes after inserting 10,000 rows. Reruns. Inserts the same 10,000 rows again. Duplicates.

Fix: Use MERGE (upsert) — update if exists, insert if not. Or partition replace — delete the partition and rewrite from scratch.

**Example 2 — payment service:** Rider charged Rs 500. Request succeeds on payment gateway but network times out before response reaches your server. Server retries. Without an idempotency key, rider gets charged Rs 1000.

Fix: Generate a unique `idempotency_key` (e.g. `trip_id + user_id + amount`) before the first attempt. Send it with every retry. Gateway returns the original result instead of processing again.

**Example 3 — Spark partition replace:** Job recomputes orders partition for `2026-06-01`. Overwrites the entire partition. If it reruns, it overwrites again with the same data. Safe.

**Rule of thumb:** If your pipeline uses plain INSERT or append, ask — what happens if this runs twice? If the answer is duplicates, make it idempotent.

---

### 5. History / SCD (Slowly Changing Dimensions)

Do you need to track how dimension data changed over time, or just the current state?

**Type 1 — no history:** Customer changes address. Just update the row. Old address is gone. Use when history doesn't matter (e.g. fixing a typo).

**Type 2 — full history:** Keep old row, add new row. Use surrogate keys in fact tables so a January sales record correctly points to the Hyderabad version of the customer, not today's Delhi version.

| user_id | address | start_dt | end_dt | sk | active |
|---|---|---|---|---|---|
| 1 | Hyderabad | Jan 1 | Feb 1 | 11 | N |
| 1 | Delhi | Feb 1 | null | 12 | Y |

**Type 3:** Stores only current and previous value. Simple but loses older history.

**Type 4:** Main table = current state. Separate audit table logs all changes with timestamps.

> **In interviews:** If the question involves historical accuracy in reporting or model training, Type 2 is almost always the right answer. Mention surrogate keys.

---

### 6. Late Data / Deduplication

In distributed systems, events don't always arrive in order. A Kafka message from 3 hours ago can arrive now.

**Watermark:** Define how late you'll accept data. "I will process events up to 2 hours late. Anything older gets dropped or goes to a corrections table."

**Lookback window:** Instead of only processing the last batch, reprocess the last 2-3 batches. Catches late arrivals without full reprocessing.

**Deduplication:** Define what makes a record a duplicate — `event_id` alone? `user_id + event_type + timestamp`? Then dedup before writing:

```python
# Spark
df.dropDuplicates(['event_id'])
```

```sql
-- SQL
SELECT * FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY received_at) AS rn
  FROM events
) WHERE rn = 1
```

---

### 7. Storage Tradeoff

**Row vs columnar:** Row store (Postgres) writes and reads full rows fast — OLTP. Columnar (Parquet, Redshift) reads specific columns across billions of rows fast — OLAP.

**Star vs snowflake:** Star = fact table joins to denormalized dims. Fewer joins, faster analytics. Snowflake = dims are normalized. Less storage, more joins. Use star for reporting.

**Normalized vs denormalized:** Normalized = split into many tables, no redundancy, enforced integrity — OLTP. Denormalized = one fat pre-joined table — analytics and ML feature stores.

---

### 8. CDC (Change Data Capture)

A way to capture every insert, update, and delete in a source database — without running expensive queries against it. CDC reads the database's transaction log directly.

**Example:** Orders DB gets 10,000 updates/minute. Debezium tails the Postgres WAL and publishes each changed row to Kafka. Your pipeline consumes from Kafka — source DB never touched by pipeline queries.

**Tools:** Debezium (open source), AWS DMS, Google Datastream.

**When to use:**
- Near-real-time pipelines
- When you need to capture deletes
- When you can't add an `updated_at` column
- When the source DB is too busy to query directly

---

### 9. Normalization vs Denormalization

**Normalized:** Data split into related tables to eliminate redundancy. To get a full order record you join 3 tables. Good for OLTP — write once, reference everywhere.

```sql
orders(order_id, customer_id, product_id, amount)
customers(customer_id, name, city)
products(product_id, name, category)
```

**Denormalized (feature store):** Everything pre-joined and pre-aggregated into one fat row per customer. ML model reads this 50M times/day — no joins at inference time. Higher storage, complex updates — worth it for read-heavy analytics.

---

### 10. Data Contracts

A formal agreement between the team producing data and the team consuming it. Defines schema, data types, nullability, and expected values.

**The problem:** Orders team renames `order_amount` to `total_amount`. Your Spark job silently produces nulls for two days. Revenue reports are wrong.

**The fix:** Define a contract: "orders table will always have `order_amount` as a non-null float. Schema changes require 2-week notice and versioning." Validate at ingestion with Great Expectations or dbt tests. Fail loudly at entry point.

> **In interviews:** Mention data contracts when the question involves multiple source teams or a data mesh architecture. Signals operational maturity.

---

### 11. Backfilling

When you build a new pipeline or feature, you often need to recompute historical data. Backfilling is reprocessing history at scale efficiently.

**The problem:** Churn model needs 2 years of customer features on day 1. 50M customers x 730 days = 36.5B rows to compute. One giant job kills the cluster, takes days, and if it fails halfway you start over.

**How to do it efficiently:**

- **Partition your backfill** — one job per day (or week). Each job is small, independently restartable, and idempotent (partition replace per day).
- **Parallelise across the cluster** — submit all 730 daily jobs simultaneously or in batches of 30. Spark distributes partitions. No single job hogs everything.
- **Separate backfill from production** — run on a separate cluster or with lower priority so live pipelines aren't starved.
- **Make each unit idempotent** — if the job for `2025-01-15` fails, rerun only that day. Partition replace makes this safe.
- **Use incremental checkpointing** — track which days completed. Resume from the last failed day, not from scratch.

```python
backfill_dates = pd.date_range('2024-01-01', '2025-12-31')
for date in backfill_dates:
    spark.sql(f'''
        INSERT OVERWRITE TABLE customer_features
        PARTITION (dt='{date}')
        SELECT ... FROM raw_events WHERE event_date = '{date}'
    ''')
```

> **In interviews:** Mention backfilling whenever the question involves historical data, model training, or a new pipeline on an existing system.

---

## Scenarios

### Data Scenario 1: Incremental Pipeline for Orders Table

Design a pipeline to keep a reporting table fresh from an OLTP orders DB.

- **Scale:** 50M orders/day, 500B total rows — partition on `order_date`, columnar storage essential
- **Freshness:** Business wants hourly reports — batch is fine, streaming is overkill
- **Idempotency:** Partition replace per hour — safe to rerun, no duplicates
- **Late data:** 2-hour lookback window on `updated_at` to catch late updates
- **History:** Order status changes (`placed → shipped → delivered`) — Type 2 SCD on status, surrogate key in fact table
- **Storage:** Star schema — orders fact, `dim_customer`, `dim_product` — denormalized for read-heavy analytics

---

### Data Scenario 2: Customer 360 / Churn Prediction Feature Store

Aggregate customer behaviour from clickstream, orders, and support tickets into a feature table for an ML churn model.

- **CDC:** Orders DB changes flow via Debezium → Kafka without querying the source DB directly
- **Late data / dedup:** Clickstream events arrive out of order — watermark of 2 hours, dedup on `session_id + event_id`
- **Normalization vs denormalization:** Sources are normalized. Feature store is one fat denormalized row per customer — model reads it millions of times, no joins at inference time
- **Idempotency:** Feature recomputation uses partition replace on `customer_id` range — safe to rerun
- **SCD:** Customer tier (Gold/Silver/Bronze) is Type 2 — historical model training sees the tier at the time of the event, not today's
- **Storage:** Parquet/Delta columnar — model training reads specific feature columns across all 50M customers
- **Backfilling:** 2 years of history needed on day 1. Partition by day, run 730 jobs in parallel on a separate cluster, each does partition replace for one day — independently restartable
- **Data contracts:** Clickstream and orders teams must version schema changes — validate at ingestion with Great Expectations, fail loudly at entry point

---

## Sample Interview Questions

### Q1. Your hourly pipeline ingests orders and appends to a reporting table. A job fails mid-run and re-executes. How do you prevent duplicates?

Switch from plain INSERT/append to **partition replace**. Define the partition unit (e.g. `order_date + hour`). Each run deletes the target partition and rewrites it entirely from source. Since the source data for that window is deterministic, reruns are safe. If you need row-level upsert instead, use a MERGE statement keyed on `order_id` — update if exists, insert if not. The key principle: every pipeline unit must produce the same output no matter how many times it runs.

---

### Q2. An ML churn model was trained on current customer data. Six months later, the business asks why the model's historical accuracy metrics look wrong. What's the likely cause and how would you fix it?

The fact table probably joined to the **current** dimension row for every historical record, not the version that was active at the time of the event. Fix: implement **SCD Type 2** on `dim_customer` — keep old rows with `start_dt`, `end_dt`, `active` flags and a surrogate key. Fact rows store the surrogate key, not `customer_id`. Historical joins then return the customer's tier/city as it was at that moment. For model retraining, join with the condition: `event_date BETWEEN dim.start_dt AND COALESCE(dim.end_dt, '9999-12-31')`.

---

### Q3. You need to build a feature store for 50M customers using 2 years of historical data. Walk me through the backfill strategy.

Never run one giant job — it kills the cluster and a mid-run failure means starting over. Partition the work by day (730 partitions), submit all jobs in parallel batches of ~30 on a **separate cluster** so live pipelines aren't starved. Each daily job does a **partition replace** — idempotent by design, so any single day can be rerun independently. Track completed days in a checkpoint table; if the run is interrupted, resume from the last failed day. Once backfill is complete, switch the incremental job to process only new days using the same partition-replace pattern.

---

### Q4. The source orders DB is too busy to query directly. How do you keep your downstream pipeline fresh?

Use **CDC via Debezium** tailing the Postgres WAL. Debezium publishes every insert/update/delete as a Kafka message. Your pipeline consumes from Kafka at its own pace — the source DB is never touched by pipeline queries. This also captures **deletes**, which a periodic `SELECT WHERE updated_at > last_run` query would miss entirely. For the pipeline side, handle late-arriving CDC events with a watermark and a lookback window of 1-2 batches.

---

### Q5. A schema change in an upstream source table breaks your Spark pipeline silently — nulls appear in revenue columns for two days before anyone notices. How do you prevent this?

This is a **data contract** failure. The fix has two parts. First, establish a contract with the upstream team: field names, types, nullability, and a required notice period (e.g. 2 weeks) for breaking changes. Second, **validate at ingestion** using Great Expectations or dbt schema tests — assert that `order_amount` is a non-null float before any downstream transformation runs. Fail loudly and immediately at the entry point so the pipeline stops rather than propagating bad data silently.

---

### Q6. When would you choose a star schema over a snowflake schema, and when would you flip that choice?

**Star schema** for reporting and analytics: dimension tables are denormalized, so a revenue dashboard needs at most one join per dimension — fast query execution and simple SQL. **Snowflake schema** when storage cost is a real constraint and write performance on dimensions matters — fewer redundant values. In practice for a senior DE role, star wins almost every time for OLAP workloads; the storage savings from snowflake rarely justify the join complexity. Only consider snowflake if a dimension has large text attributes that repeat heavily and storage is genuinely limited.

---

### Q7. Your clickstream pipeline receives events out of order. How do you handle late data without reprocessing everything from the beginning?

Use two mechanisms together. First, set a **watermark** — e.g. 2 hours — so the engine knows to wait up to 2 hours for late events before finalizing a window. Events older than the watermark go to a corrections table rather than blocking the main pipeline. Second, use a **lookback window**: re-read the last 2-3 batches on every run. This catches arrivals that fell just outside the watermark without a full historical reprocess. Combine with deduplication on `session_id + event_id` using `ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY received_at) = 1` before writing.

---

### Q8. How do you design a pipeline for a table where you cannot add an `updated_at` column and deletes must be propagated downstream?

A timestamp-based incremental approach is impossible without `updated_at`, and it can never detect deletes. The right answer is **CDC**. Use Debezium to tail the source DB's WAL — it captures inserts, updates, and deletes as discrete events without modifying the source schema. Publish to Kafka, consume downstream. For deletes, the CDC event carries the deleted row's primary key; apply a soft-delete flag or hard-delete on the target table. If Debezium is not available, AWS DMS or Google Datastream provide the same capability in managed form.

---

### Q9. A new data product team wants to consume your pipeline's output. What do you put in place before they go live?

Establish a **data contract**: agree on table name, column names, data types, nullability, key uniqueness, and expected row volume ranges. Document the SLA — how fresh the data will be and the agreed maintenance window. Add **validation checks at ingestion** (Great Expectations or dbt tests) that run before data reaches the output table, so schema drift is caught at source rather than discovered downstream. Version the contract — any breaking change requires a new table version or a deprecation notice period. This makes your pipeline a reliable product, not just a script.

---

### Q10. You're asked to design the storage layer for an ML feature store serving 50M customers. What format, schema style, and key decisions matter?

**Format:** Parquet or Delta — columnar, so model training reads only the feature columns needed without loading full rows. Delta adds ACID writes and time-travel, useful for point-in-time correct feature retrieval. **Schema style:** fully denormalized — one fat row per `customer_id`, all features pre-joined and pre-aggregated. ML inference reads this millions of times per day with no tolerance for join latency. **Partitioning:** by `customer_id` range or hash for parallel training reads; by `dt` for incremental daily refreshes. **Idempotency:** every daily refresh is a partition replace — safe to rerun. **SCD awareness:** store features as they were at event time using Type 2 surrogate keys for any slowly changing dimension so historical model evaluation is accurate.
