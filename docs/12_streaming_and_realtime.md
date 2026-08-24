# 12 — Streaming & Real-Time Data Systems

> **How to use this doc:** This is a **scaffold** — the structure, keyword table, and concept skeletons are in place; the `[fill]` markers are where *your own* experience/opinions go (same pattern as [15 Databricks](15_databricks_platform.md)). Streaming is your biggest true gap: your resume is batch/Spark/Airflow, so an interviewer probes here to see if you understand **event-time semantics, delivery guarantees, and state** — not just "I used Kafka once." Read the keyword table for a 60-second warm-up, then drill §3 (semantics), §4 (guarantees), and §7 (Kafka/Kinesis) hardest — those are where batch engineers get exposed. Hands-on lab: Spark Structured Streaming runs locally ([`hands_on/spark/16_structured_streaming.ipynb`](../hands_on/spark/16_structured_streaming.ipynb)); an AWS Kinesis→Flink/Spark lab is *[fill: build if you want live reps]*.

---

> ### THE GOLDEN RULE
> A stream is an **unbounded, append-only log of events ordered by time**. Every hard problem in streaming comes from two facts: (1) the stream **never ends**, so you can't "wait for all the data" — you commit to answers on *windows* and *triggers*; and (2) events **arrive out of order and late**, so "when did it happen" (event time) is not "when did we see it" (processing time). **Watermarks, windows, and delivery guarantees are the three answers to those two facts** — if you can reason about all three, you can reason about any streaming system.

---

> **How this doc relates to the others:** [07 Spark Internals](07_spark_internals.md) owns the Spark *execution* engine and has the runnable Structured Streaming notebook (`16`) — this doc covers streaming *concepts* and the non-Spark engines (Kafka, Kinesis, Flink), not Spark's shuffle/AQE. [11 Lakehouse Table Formats](11_lakehouse_table_formats.md) owns the **streaming sink** side (Delta/Iceberg/Hudi as exactly-once streaming targets, MERGE-based CDC) — reference it, don't repeat. [17 DE System Design](17_de_system_design_framework.md) covers *where* streaming fits in a pipeline design (Lambda vs Kappa, when you actually need real-time). [14 AWS Refresher](14_aws_refresher.md) has the Kinesis/MSK/KDA service facts. This doc is **the streaming-semantics surface** an interviewer probes when the JD says "real-time" or "event-driven."

---

## Table of Contents

1. [Keywords — Quick Reference](#keywords--quick-reference)
2. [Detailed Definitions + Examples](#detailed-definitions--examples)
   - 1. Batch vs Streaming — and when you actually need streaming
   - 2. The Streaming Data Model (event, log, offset, partition)
   - 3. Event Time vs Processing Time, Watermarks, Windows, Triggers
   - 4. Delivery Guarantees: at-most / at-least / exactly-once
   - 5. State, Checkpointing & Fault Tolerance
   - 6. Streaming Joins & Stream–Table Duality
   - 7. Kafka & Kinesis (the transport layer) + AWS MSK
   - 8. Processing Engines: Spark Structured Streaming vs Flink
   - 9. CDC → Streaming (Debezium / AWS DMS) and the lakehouse sink
   - 10. Lambda vs Kappa; reprocessing, replay & backpressure
3. [Scenarios](#scenarios)
4. [Sample Interview Questions](#sample-interview-questions)

---

## Keywords — Quick Reference

| Keyword | One-line definition |
|---|---|
| **Stream** | An unbounded, append-only, time-ordered sequence of immutable events |
| **Event** | A single immutable record of "something happened at time T" (click, trade, sensor reading) |
| **Log** | The durable ordered storage abstraction under a stream; readers track a position (offset) into it |
| **Offset** | A consumer's monotonic position in a partition; committing it = "I've processed up to here" |
| **Partition / shard** | The unit of parallelism and ordering — order is guaranteed *within* a partition, never across |
| **Producer / consumer** | Writer of events / reader of events; consumers form **groups** to share partitions |
| **Consumer group** | A set of consumers that split a topic's partitions so each partition is read by exactly one member |
| **Event time** | When the event actually occurred (in the payload) — the "correct" time for windowing |
| **Processing time** | When your engine observed the event — easy but wrong under delay/replay |
| **Watermark** | The engine's assertion "I've probably seen all events up to time T" — the trigger to close windows and drop late data |
| **Window** | A finite slice of an unbounded stream you aggregate over: **tumbling** (fixed, non-overlapping), **sliding** (overlapping), **session** (gap-based) |
| **Trigger** | What causes the engine to emit results (every N seconds, every micro-batch, continuously) |
| **Late data** | Events arriving after their window's watermark passed; dropped, or handled with `allowedLateness`/side outputs |
| **At-most-once** | May lose events, never duplicates (fire-and-forget) |
| **At-least-once** | Never loses events, may duplicate (retry without dedup) — the common default |
| **Exactly-once** | Each event affects state once, even across failures — via idempotency or transactions, not magic |
| **Idempotency** | Reprocessing the same event yields the same result (upsert by key, dedup on event id) |
| **Checkpoint** | Periodic durable snapshot of stream position + operator state, enabling exactly-once recovery |
| **State** | Data an operator keeps between events (running counts, join buffers, session state) |
| **State store** | Where operator state lives (Spark: HDFS/RocksDB-backed; Flink: RocksDB + checkpoints) |
| **Stream–table duality** | A table is the current state of a stream's log; a stream is the changelog of a table (Kafka Streams / KSQL core idea) |
| **Stream–stream join** | Joining two streams within a time bound, buffered in state until the watermark expires |
| **Kafka** | Distributed partitioned log; pull-based, offset-managed, retention-based, replicated by ISR |
| **Kinesis Data Streams** | AWS's managed stream; **shards** (not partitions), KCL consumers, 24h–365d retention |
| **MSK** | AWS **Managed Streaming for Kafka** — real Kafka, AWS-operated brokers/ZooKeeper/KRaft |
| **Log compaction** | Kafka retention mode that keeps only the latest value per key — turns a topic into a materialized table |
| **CDC** | Change Data Capture — turn a database's commit log into a stream of row changes (Debezium, AWS DMS) |
| **Backpressure** | Slowing producers/ingestion when a downstream operator can't keep up, to avoid unbounded buffering |
| **Lambda architecture** | Parallel batch + speed layers reconciled at query time |
| **Kappa architecture** | One streaming layer for everything; reprocess by replaying the log |
| **Micro-batch** | Spark's model: stream processed as a series of tiny deterministic batches |
| **Continuous / true streaming** | Flink's model: per-event processing, sub-millisecond latency |

---

## Detailed Definitions + Examples

### 1. Batch vs Streaming — and when you actually need streaming
- **Batch:** bounded input, process all of it, produce a result, stop. You control completeness (the data is all there).
- **Streaming:** unbounded input, produce continuously-updated results, never stop. You *never* have "all the data."
- **The senior-level point interviewers want:** streaming is a **cost/complexity tax you take on for latency**. Most "real-time" requirements are actually "fresh every few minutes," which micro-batch or scheduled Spark solves at a fraction of the operational cost. Push back on premature streaming.
- **When you genuinely need it:** fraud/risk scoring, real-time inventory/pricing, alerting/monitoring, user-facing personalization, anything where a minutes-late answer is a *wrong* answer.
- *[fill: your batch-vs-stream judgment — at GS, what was actually streamed vs "near-real-time batch"? Name a case where batch was the right call despite a "real-time" ask.]*

### 2. The Streaming Data Model (event, log, offset, partition)
- **The log is the primitive.** Kafka/Kinesis are not queues — they're **durable, replayable logs**. A queue deletes on read; a log keeps events for a retention window and lets many consumers read at their own offsets.
- **Ordering is per-partition only.** Global order across partitions does not exist. If you need per-key order, **partition by that key** so all its events land in one partition.
- **Offsets are the consumer's responsibility.** Committing an offset is a promise. *When* you commit (before vs after processing) is exactly what decides at-least-once vs at-most-once (§4).
- **Retention decouples producers from consumers.** A consumer can be down for hours and catch up by replaying — the log is the buffer.
- *[fill: your Kafka/Kinesis production touchpoints — partitioning key choices, retention you ran, consumer lag incidents.]*

### 3. Event Time vs Processing Time, Watermarks, Windows, Triggers
- **This is THE streaming interview topic for a batch engineer.** If you nail this section you clear most streaming screens.
- **Event time vs processing time:** aggregate on **event time** (in the payload) so results are correct under delay, replay, and out-of-order arrival. Processing time is only acceptable when you truly don't care about correctness (rough dashboards).
- **Watermark:** the engine's moving assertion "no more events older than T will arrive." It's a **heuristic** (e.g. `max event time seen − 5 min`), not a guarantee. It's the lever that trades **latency vs completeness**: a longer watermark waits longer (more complete, higher latency); a shorter one emits sooner (lower latency, drops more late data).
- **Windows:**
  - **Tumbling** — fixed, non-overlapping (per-minute counts).
  - **Sliding** — fixed size, overlapping by a slide interval (5-min count updated every 1 min).
  - **Session** — dynamic, closed after a gap of inactivity (user session = events until 30-min idle).
- **Triggers / output modes:** when results are emitted and how (Spark: `append`/`update`/`complete`; trigger interval). Append can't emit an aggregate until its window's watermark closes — a common gotcha.
- **Late data:** past the watermark → dropped by default, or routed to a side output / handled with `allowedLateness` for a correction.
- *[fill: watermark value you'd choose for a given SLA, and why. Have a concrete number.]*

### 4. Delivery Guarantees: at-most / at-least / exactly-once
- **The three:** at-most-once (may lose, no dupes) · at-least-once (no loss, may dupe) · exactly-once (each event affects state once).
- **Where the guarantee actually comes from — say this precisely:** "exactly-once" is almost never the transport being magic. It's **at-least-once delivery + idempotent/transactional sinks**:
  - **Idempotent sink:** upsert by primary key or dedup on an event id, so a replay is a no-op. (This is where **doc 11** MERGE / Delta / Iceberg comes in — a lakehouse `MERGE` sink makes reprocessing safe.)
  - **Transactional sink:** engine writes offset + output atomically (Flink two-phase commit; Kafka transactions; Spark's checkpoint + idempotent file commit).
- **The trap answer:** claiming "Kafka gives exactly-once" without qualifying that it's exactly-once *within Kafka* (transactions across topics) and still needs an idempotent external sink.
- *[fill: how you'd make a specific pipeline exactly-once end-to-end — pick idempotent-upsert vs transactional and defend it.]*

### 5. State, Checkpointing & Fault Tolerance
- **Stateless vs stateful operators:** map/filter are stateless (trivial recovery). Aggregations, windows, joins, dedup are **stateful** — they hold data between events, and that state must survive failure.
- **Checkpoint = periodic durable snapshot** of (a) stream positions and (b) operator state. On failure the engine rewinds to the last checkpoint and replays — hence at-least-once, upgraded to exactly-once by an idempotent/transactional sink.
- **State backends:** Spark keeps state in memory + HDFS/S3 (RocksDB state store option); Flink uses RocksDB with incremental checkpoints, which is why Flink scales to huge state.
- **State grows unbounded unless you bound it** — TTL, watermark-driven eviction of expired windows, session gaps. Unbounded joins/dedup are the classic "job OOMs after 3 days" failure.
- *[fill: biggest-state operator you've reasoned about; how you'd cap it.]*

### 6. Streaming Joins & Stream–Table Duality
- **Stream–table duality:** a **table** is the snapshot of a log's latest-per-key state; a **stream** is the changelog of a table. Compaction (§7) is how a topic *becomes* a table.
- **Join types:**
  - **Stream–static/table join** — enrich events with a slowly-changing dimension (lookup table broadcast into the stream). Common, cheap.
  - **Stream–stream join** — join two live streams within a **time bound**; both sides buffer in state until the watermark lets them expire. Without the bound, state is unbounded.
- **Why the time bound matters:** it's the difference between a bounded, recoverable join and a memory leak. Interviewers push on "what happens to state here."
- *[fill: an enrichment join you've built (even in batch) and how it'd change as a stream.]*

### 7. Kafka & Kinesis (the transport layer) + AWS MSK
- **Kafka core:** topics → partitions → replicated across brokers (ISR = in-sync replicas). Pull-based consumers, offset-committed, retention by time/size, **log compaction** for keyed "table" topics. Ordering per-partition.
- **Kinesis Data Streams (AWS-native):** the managed analog. **Vocabulary and gotchas differ — this is your MWAA-style blind spot, learn them cold:**
  - Unit is a **shard** (not partition); throughput is **per-shard** (1 MB/s or 1000 rec/s in; 2 MB/s out). You scale by **resharding** (split/merge), not by adding partitions freely.
  - **Partition key** hashes records to shards — same key → same shard → ordered (same as Kafka).
  - Consumers use the **KCL** (checkpoints to a **DynamoDB** table — a hidden dependency exactly like MWAA's Postgres) or **enhanced fan-out** for dedicated per-consumer throughput.
  - Retention 24h default, extendable to 365d.
- **MSK vs Kinesis — the interview trade-off:** MSK is *real* Kafka (portable, huge ecosystem, you operate more, connect via standard clients) — pick it when you need Kafka APIs/Connect/ecosystem or multi-cloud portability. Kinesis is lower-ops, tighter AWS integration (Firehose, Lambda triggers), but AWS-locked and shard-throughput-bound. **Firehose** ≠ Streams: Firehose is zero-ops delivery to S3/Redshift/OpenSearch with buffering, no replay.
- *[fill: which you'd pick for a given scenario and why — and whether you've touched MSK/Kinesis directly or only conceptually. Be honest, then show you know the trade-off.]*

### 8. Processing Engines: Spark Structured Streaming vs Flink
- **Spark Structured Streaming (your home turf):** **micro-batch** — the stream is processed as a series of small deterministic batches, reusing the batch DataFrame API + Catalyst. Latency ~seconds. Exactly-once via checkpoint + idempotent sinks. `foreachBatch` lets you MERGE into Delta/Iceberg per batch (the CDC pattern). Continuous-processing mode exists but is niche.
  - You already have the runnable version: [`hands_on/spark/16_structured_streaming.ipynb`](../hands_on/spark/16_structured_streaming.ipynb).
- **Flink (your gap — know the framing):** **true per-event** streaming, sub-ms latency, first-class event-time/watermarks/state, two-phase-commit exactly-once sinks, superior large-state handling (incremental RocksDB checkpoints). On AWS = **Managed Service for Apache Flink** (formerly Kinesis Data Analytics / KDA).
- **How to answer "Spark or Flink?":** Spark when you're already in a Spark/lakehouse shop and seconds-latency micro-batch is fine (most DE work) — one engine for batch + stream. Flink when you need true low-latency, complex event-time logic, or very large long-lived state. Don't oversell Flink experience you don't have; show you know *why* it exists.
- *[fill: your honest Spark-streaming depth; one thing you'd need to learn to run Flink in prod.]*

### 9. CDC → Streaming (Debezium / AWS DMS) and the lakehouse sink
- **CDC turns a database into a stream:** read the DB's commit log (WAL/binlog) and emit row-level inserts/updates/deletes as events. Tools: **Debezium** (onto Kafka), **AWS DMS** (onto Kinesis/Kafka/S3).
- **The canonical modern pipeline:** DB → CDC → Kafka/Kinesis → Spark/Flink → **MERGE into Delta/Iceberg/Hudi** (doc 11). The lakehouse table is the exactly-once, queryable sink; MERGE-by-key makes replays idempotent.
- **Why this matters for you:** it directly connects your two priority gaps — streaming (this doc) and lakehouse (doc 11). Hudi in particular was *built* for streaming upserts; this is the story that ties the labs together.
- *[fill: a CDC/ingestion pipeline you've built or would design; where you'd put the dedup/upsert.]*

### 10. Lambda vs Kappa; reprocessing, replay & backpressure
- **Lambda:** a batch layer (accurate, slow) + a speed/streaming layer (fast, approximate), merged at query time. Robust but you maintain **two codebases** for the same logic — its main criticism.
- **Kappa:** one streaming layer for everything; to "reprocess" you **replay the log** from an offset through the same code. Simpler, but demands long retention and replayable, idempotent logic.
- **Reprocessing/replay:** because the log is durable, a bug fix = reset offsets and replay. This is a superpower batch doesn't have — *if* your sink is idempotent.
- **Backpressure:** when a downstream operator lags, the engine must slow intake (Spark `maxOffsetsPerTrigger`/`maxRatePerPartition`; Flink credit-based flow control) instead of buffering unboundedly and OOMing.
- *[fill: your take — is Kappa realistic for the pipelines you know, or is Lambda still the pragmatic answer? Defend it.]*

---

## Scenarios

> *[fill: work these cold like the other docs — attempt first, then grade. Suggested set:]*
>
> 1. **"Real-time fraud scoring, <2s p99."** Design the pipeline end-to-end. Which transport, which engine, event-time or processing-time, exactly-once how? Where's the state and how is it bounded?
> 2. **"Daily revenue dashboard, must be fresh within 5 min."** Trap: do you even need streaming? Argue micro-batch vs true streaming on cost.
> 3. **"Out-of-order and late-arriving IoT events, some hours late."** Pick a watermark and windowing strategy; say exactly what happens to a 3-hour-late event and how you'd correct it.
> 4. **"CDC from an OLTP DB into a queryable lakehouse table."** Debezium/DMS → Kafka/Kinesis → MERGE into Delta/Hudi. Make it exactly-once. (Ties to doc 11 + the AWS labs.)
> 5. **"A stateful streaming job OOMs after 4 days."** Diagnose: which operator, why state grew unbounded, how you cap it.

---

## Sample Interview Questions

> *[fill: draft crisp answers — these are the high-probability senior-DE streaming questions.]*
>
> 1. Event time vs processing time — why does it matter, and what breaks if you use processing time?
> 2. What is a watermark, and how does its value trade latency against completeness?
> 3. How do you actually achieve exactly-once end-to-end? (Expect the follow-up: "so is Kafka exactly-once?")
> 4. Tumbling vs sliding vs session windows — give a real use case for each.
> 5. Kafka vs Kinesis vs MSK vs Firehose — when each?
> 6. Spark Structured Streaming vs Flink — micro-batch vs true streaming; when would you reach for Flink?
> 7. How does checkpointing give fault tolerance, and why isn't it exactly-once by itself?
> 8. How do you bound state in a stream–stream join / dedup so the job doesn't OOM?
> 9. Lambda vs Kappa — which and why, for a pipeline you'd design?
> 10. Design a CDC → lakehouse pipeline that survives replays. (The doc-09 tie-in.)
> 11. A consumer is lagging and falling further behind — how do you diagnose and fix it (backpressure, partitions, slow sink)?
> 12. Why is ordering only guaranteed within a partition, and how do you get per-key ordering?

---

> **Drill priority:** §3 (event-time/watermarks), §4 (exactly-once), §7 (Kafka/Kinesis gotchas) — a batch engineer who nails these three reads as "gets streaming." Everything else is supporting. Do the Structured Streaming notebook for hands-on reps; build the AWS Kinesis lab only if you want live experience to talk about.
