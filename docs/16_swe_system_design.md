# 16 — SWE System Design: Core Concepts

> **How to use this doc:** Read the keyword table for a 60-second warm-up before any interview. Then drill the numbered concepts + scenarios. The sample Q&A at the bottom is for mock-interview practice — cover the answer, try to speak it aloud, then check.

---

> ### THE GOLDEN RULE
> There is no "best." Best changes when the requirement changes.
> Always ask: **best for what workload, what scale, what access pattern?**

---

## Table of Contents

1. [Keywords — Quick Reference](#keywords--quick-reference)
2. [Detailed Definitions + Examples](#detailed-definitions--examples)
   - 1. Scale / Estimates
   - 2. Consistency vs Availability (CAP)
   - 3. ACID
   - 4. BASE vs ACID
   - 5. Sharding
   - 6. Load Balancing
   - 7. Horizontal vs Vertical Scaling
   - 8. Message Queues
   - 9. Back-of-envelope Estimation
   - 10. Caching
   - 11. Observability
   - 12. Security / Access Control
   - 13. Geo-indexing
   - 14. WebSockets vs Polling
   - 15. Rate Limiting
   - 16. Serialization & the Boundary Tax
3. [Scenarios](#scenarios)
4. [Sample Interview Questions](#sample-interview-questions)

---

## Keywords — Quick Reference

| Keyword | One-line definition |
|---|---|
| **QPS** | Queries Per Second — the core throughput metric; establish peak QPS before designing anything |
| **DAU** | Daily Active Users — starting point for all back-of-envelope estimates |
| **CAP theorem** | A distributed system can guarantee at most two of: Consistency, Availability, Partition-tolerance |
| **Eventual consistency** | All replicas converge to the same value given time — acceptable for most read-heavy systems |
| **Strong consistency** | Every read sees the latest write — required for money and critical state |
| **ACID** | Atomicity, Consistency, Isolation, Durability — guarantees required for transactions involving money, seats, inventory |
| **Atomicity** | All steps in a transaction succeed or none do — never partially applied |
| **Isolation** | Concurrent transactions don't interfere with each other |
| **Durability** | Committed data survives crashes — written to WAL before commit acknowledged |
| **BASE** | Basically Available, Soft state, Eventually consistent — the model for most NoSQL/distributed systems |
| **Sharding** | Splitting data across multiple independent databases by a shard key — used when write load exceeds one DB's capacity |
| **Shard key** | The field used to decide which shard a record belongs to (e.g. `user_id % N`) |
| **Consistent hashing** | Distributes keys across shards so adding/removing a shard moves the minimum amount of data |
| **Hot shard** | One shard receives disproportionate traffic because the shard key has skewed distribution |
| **Horizontal scaling** | Add more machines — requires stateless design, needs a load balancer |
| **Vertical scaling** | Make the existing machine bigger — simple but has a hard ceiling and is a single point of failure |
| **Load balancer** | Distributes incoming requests across multiple service instances; removes failed instances via health checks |
| **L4 load balancer** | Routes by IP/TCP — fast, no HTTP awareness |
| **L7 load balancer** | Routes by HTTP headers/URL paths — can route `/api/payments` to payment service (AWS ALB, Nginx) |
| **Sticky sessions** | Routing same user to same server instance — avoided by storing session state in Redis instead |
| **Message queue** | Buffer between producer and consumer — decouples them so a spike in writes doesn't overwhelm the consumer |
| **Kafka** | High-throughput message queue; messages retained and replayable — use for event streaming, CDC, audit logs |
| **SQS** | AWS managed queue; messages deleted after acknowledgement — use for task queues and microservice decoupling |
| **Dead-letter queue (DLQ)** | Messages that fail after N retries go here for inspection, avoiding blockage of the main queue |
| **Consumer offset** | Kafka's record of how far a consumer has read — restart from this point on crash |
| **Cache-aside** | App checks cache first; on miss reads DB, writes to cache — the most common caching pattern |
| **Write-through** | Every DB write also updates the cache — always fresh but slightly slower writes |
| **TTL** | Time-to-live — how long a cached value is valid before it expires |
| **Cache invalidation** | When a DB update happens, either let TTL expire or explicitly delete the cache key |
| **Redis** | In-memory key-value store; ~100K ops/second per node — used for caching, rate limiting, geo-indexing, session state |
| **Observability** | Three pillars: metrics (what's happening), logs (what happened), traces (which service caused slowdown) |
| **p99 latency** | The 99th-percentile response time — the worst experience 1 in 100 users sees |
| **AuthN** | Authentication — who are you? (JWT, OAuth, API key) |
| **AuthZ** | Authorization — what are you allowed to do? (IAM roles, RBAC) |
| **JWT** | JSON Web Token — signed token validated at API gateway to authenticate requests |
| **Geo-indexing** | Encoding locations as cell IDs (geohash, S2) so nearby-driver queries are fast bounded lookups, not full table scans |
| **Geohash** | Encodes lat/lng as a short alphanumeric string; neighbouring cells share a prefix |
| **Redis GEORADIUS** | Redis command that finds all keys within a radius of a location — backed by geohash internally |
| **WebSocket** | Persistent bidirectional TCP connection — server pushes updates without repeated HTTP overhead |
| **Long polling** | Client keeps connection open until server has an update — better than polling, worse than WebSocket |
| **Token bucket** | Rate limiting algorithm: N tokens, refill at fixed rate; allows bursting up to N then throttles |
| **Leaky bucket** | Rate limiting algorithm: requests processed at a fixed rate; excess dropped — smooths bursts |
| **Sliding window** | Rate limiting: counts requests in a rolling time window — more accurate than fixed window |
| **429** | HTTP status for Too Many Requests — returned when rate limit is exceeded |
| **Exponential backoff** | Retry strategy: wait 1s, 2s, 4s, 8s … between retries — avoids thundering herd on failure |

---

## Detailed Definitions + Examples

### 1. Scale / Estimates

Before designing anything, establish the numbers. State them out loud. This shows structured thinking and frames every subsequent decision.

**Formula template:**

```
DAU x actions/day         = daily requests
daily requests / 86,400   = avg QPS
avg QPS x 3               = peak QPS  (rule of thumb)
daily requests x record size = daily storage
daily storage x 365       = annual storage
```

**Example (URL shortener):** 100M URLs/month → 38 QPS writes. 10B redirects/month → 3,800 QPS reads. Peak reads ~11,400 QPS. Storage: 100M x 500 bytes = 50GB/month.

Conclusion: read-heavy by 100x, Redis cache is non-negotiable, writes are trivial.

> **In interviews:** Always open with estimates. "Let me establish the numbers first." It frames every design decision and signals structured thinking.

---

### 2. Consistency vs Availability (CAP)

When a network partition happens, you must choose: keep serving with possibly stale data (**availability**) or stop serving until consistency is restored (**consistency**).

**Eventual consistency:** Shopping cart. If adding an item takes 200ms to propagate to all replicas, that's fine. Serve from nearest replica.

**Strong consistency:** Bank balance. Can't show Rs 10,000 on one replica and Rs 5,000 on another. Reads go to primary, or use quorum reads.

> **In interviews:** Default to eventual consistency for scale. Escalate to strong only for money or critical state.

---

### 3. ACID

The four guarantees a database transaction must provide. Critical for any system handling money, inventory, or state that must never be partially applied.

**A — Atomicity:** All steps succeed or none do. Transfer Rs 500 from A to B — if the credit to B fails, the debit from A is rolled back. Never partially applied.

**C — Consistency:** Transaction takes the DB from one valid state to another. Can't insert an order row with a `customer_id` that doesn't exist in the customers table.

**I — Isolation:** Concurrent transactions don't interfere. Two users book the last flight seat simultaneously — only one succeeds. No double booking.

**D — Durability:** Once committed, it's permanent. Payment confirmed, server crashes 1 second later — when it restarts, the payment record is still there (written to WAL before commit acknowledged).

> **In interviews:** Mention ACID whenever the question involves payments, bookings, inventory, or any operation that must not be partially applied.

---

### 4. BASE vs ACID

BASE is the model used by most NoSQL and distributed systems where strong ACID guarantees are too expensive at scale.

BASE stands for: **B**asically **A**vailable (always responds, even if stale) + **S**oft state (state may change due to propagation) + **E**ventually consistent (all replicas converge given time).

**ACID example:** Postgres bank transfer. Fully consistent, fully durable. Slower at scale due to locking and coordination.

**BASE example:** Cassandra user profile store. Profile picture update — for 500ms some nodes show old picture, some show new. Eventually all converge. Acceptable for a profile picture. Not for a bank balance.

**Rule of thumb:** Default to BASE for scale and availability. Escalate to ACID for money, seats, inventory.

---

### 5. Sharding

Splitting data across multiple completely separate databases when a single database can no longer handle the load — usually write load.

**Why not just partition?** Partitioning splits within one database. The single DB is still the bottleneck. Sharding puts different data on different machines entirely.

**Library analogy:** Partition = one building, books on different floors. Shard = multiple buildings across the city, each with their own librarian. You must figure out which building has your book.

**Example — 1B users, sharded by `user_id`:**

```
Shard 1 -> user_id % 3 = 0  (IDs: 0, 3, 6, 9...)
Shard 2 -> user_id % 3 = 1  (IDs: 1, 4, 7, 10...)
Shard 3 -> user_id % 3 = 2  (IDs: 2, 5, 8, 11...)
```

App computes `user_id % 3` and talks to the correct DB directly. This computation is the shard key.

**Problems sharding introduces:**

- **Cross-shard queries are expensive** — "all users who signed up this week" must query all shards and merge. Avoid queries without the shard key.
- **Hot shards** — one shard key value with disproportionate traffic. Use consistent hashing to distribute more evenly.
- **Rebalancing is painful** — adding a 4th shard means reshuffling data. Consistent hashing minimises movement.
- **No cross-shard ACID transactions** — you lose atomicity across shards. Design to avoid cross-shard writes.

> **When to mention:** Only when writes are the bottleneck and read replicas aren't enough. Don't propose sharding for 38 QPS writes — it's over-engineering.

---

### 6. Load Balancing

Distributing incoming traffic across multiple service instances so no single instance is overwhelmed.

**Example:** Matching service gets 50,000 req/sec. One server handles 5,000/sec. Run 10 instances behind a load balancer. Routes each request to the least-busy instance.

**Health checks:** Load balancer pings each instance every few seconds. If one goes down, it stops sending traffic there — zero-downtime failover.

**Sticky sessions:** Most modern systems store session state externally (Redis) so any instance can serve any user. Avoids needing to route the same user to the same instance.

**L4 vs L7:** L4 routes by IP/TCP (fast, dumb). L7 routes by HTTP headers and URL paths — can route `/api/payments` to the payment service and `/api/search` to the search service. L7 is what you usually mean (AWS ALB, Nginx).

---

### 7. Horizontal vs Vertical Scaling

**Vertical (scale up):** Make the existing machine bigger. Simple, no code changes. Has a hard ceiling. Single point of failure. Good for stateful systems (large Postgres primary, Redis primary).

**Horizontal (scale out):** Add more machines. No ceiling. Requires stateless design — any instance can handle any request. Needs a load balancer. Good for API servers, matching services, ML inference.

> **In interviews:** Always clarify stateless vs stateful first. Stateless = horizontal. Stateful = vertical first, then consider sharding or clustering.

---

### 8. Message Queues

A buffer between a producer and a consumer. Decouples the two so a spike in production doesn't crash the consumer.

**Without a queue:** 1.25M driver location updates/second → direct writes to DB → DB melts.

**With a queue:** 1.25M updates/second → Kafka → consumer reads at its own pace → batch writes to geo-store. Queue absorbs the spike. If consumer crashes, messages wait — nothing is lost.

**Key concepts:**

- **Producer** — writes messages to the queue (driver app sending location)
- **Consumer** — reads and processes messages (location service writing to Redis)
- **Offset / Acknowledgement** — consumer tells the queue "I've processed up to message N." Restart from N if it crashes.
- **Dead-letter queue (DLQ)** — if a message fails after N retries, goes to DLQ for inspection instead of blocking the main queue.

**Kafka vs SQS:**

| | Kafka | SQS |
|---|---|---|
| Throughput | Very high | Moderate |
| Message retention | Configurable (days/weeks) — replayable | Deleted after acknowledgement |
| Best for | Event streaming, CDC, audit logs | Task queues, microservice decoupling |
| Ops overhead | Higher (self-managed or MSK) | Zero (fully managed) |

---

### 9. Back-of-envelope Estimation

Quick calculation to establish whether your design is in the right ballpark. Reason from numbers, not gut feel.

> **Sanity-check anchors:** after you derive a number, compare it against the **real-world scale anchors** table in [00 §Real-world scale anchors](00_quick_reference.md#real-world-scale-anchors-sanity-check-your-estimate) — Instagram / YouTube / Netflix / Uber / Swiggy / Amazon / trading feeds, each with the *pattern* it illustrates (read-heavy fan-out, write firehose, spiky peak, bandwidth-bound). Use them to check your order of magnitude, not to quote as fact.

**Useful numbers to memorise:**

| Item | Size / Rate |
|---|---|
| 1 day | 86,400 seconds (~100K for easy math) |
| Average API request | 1 KB |
| Image | 100 KB |
| Video frame | 1 MB |
| Typical DB row | 100 bytes – 1 KB |
| Redis throughput | ~100K ops/second per node |
| Postgres write throughput | ~10K writes/second per node |

**Example (ride-sharing location updates):**

```
5M drivers x 1 update / 4 seconds  = 1.25M writes/second
Storage: 1.25M x 100 bytes x 86,400 = ~10TB/day

Latest-location store: 5M x 100 bytes = 500MB — fits entirely in Redis
```

---

### 10. Caching

**Cache-aside (most common):** App checks Redis first. On miss, reads from DB, stores in Redis with TTL, returns to user. Next request hits Redis, not DB.

**Write-through:** On every DB write, also update the cache. Cache always fresh but writes are slightly slower.

**TTL:** How long a cached value is valid. Short TTL = fresher data, more misses. Long TTL = more stale data, fewer misses. Match TTL to how often the data actually changes.

**Cache invalidation:** If the DB updates, when does the cache update? Let TTL expire naturally (eventual consistency) or explicitly delete the cache key on DB write.

**Example:** Surge pricing multiplier for Hyderabad. Computed from 10M trip records. Cache in Redis with 30s TTL. 50,000 riders all read from Redis — DB sees zero of those requests.

---

### 11. Observability

Three pillars: **metrics** (what's happening), **logs** (what happened and why), **traces** (which service caused the slowdown).

**Example (ride-sharing):**

- Alarm: match latency > 5s for 2 consecutive minutes → SNS to on-call
- Alarm: payment error rate > 0.1% → page immediately (revenue impact)
- Alarm: driver location lag > 10s → SNS alert (map goes stale)
- Step Function catch block: any pipeline step fails → route to DLQ + trigger SNS alert
- Dashboard: QPS, error rate, p50/p95/p99 latency tracked in real-time

> **In interviews:** Proactively mention observability after your design. Say: "I'd add alarms on latency, error rate, and queue depth. Failed jobs go to a DLQ with an SNS alert." One sentence. Signals production experience.

---

### 12. Security / Access Control

**AuthN:** Authentication — who are you? Verified via JWT tokens, OAuth, API keys.

**AuthZ:** Authorization — what are you allowed to do? Verified via IAM roles, RBAC policies.

**Example:** Each microservice gets its own IAM role. Payment service can write to payments DB but not read user profiles. Data encrypted at rest (S3 SSE-KMS) and in transit (TLS 1.2+). JWT validated at the gateway before routing.

> **In interviews:** One sentence per layer: "Each service has its own IAM role, data encrypted at rest and in transit, all endpoints require valid JWT." Don't go deep unless asked.

---

### 13. Geo-indexing

Standard databases can't efficiently answer "find all drivers within 2km of this location." Geo-indexing solves this.

**The problem:** `SELECT * FROM drivers WHERE lat BETWEEN x1 AND x2 AND lng BETWEEN y1 AND y2` — scans the entire table. At 5M drivers, unacceptably slow.

**How it works:** Divide the Earth into a grid of cells at multiple zoom levels. Each cell gets a unique ID (geohash or S2 cell). A driver maps to a cell ID. To find nearby drivers, look up the cell and its neighbours — a small, bounded set.

**Tools:**

| Tool | Notes |
|---|---|
| **Redis GEORADIUS / GEOSEARCH** | Store with `GEOADD`, query with `GEORADIUS`. In-memory, extremely fast |
| **PostGIS** | Postgres extension for geo queries. Slower than Redis but persistent and SQL-native |
| **S2 / Geohash** | Cell-based indexing. Encode location as a cell ID, index on it, look up cell + neighbours |

**Example:** Rider in Banjara Hills requests a ride. Location converted to geohash `tdr1w`. Query Redis for all drivers in `tdr1w` and the 8 surrounding cells. Returns 12 nearby drivers in under 5ms.

---

### 14. WebSockets vs Polling

**Polling:** Client asks server "any updates?" every N seconds. Simple. Wasteful — most polls return nothing. At 5M riders polling every 4 seconds = 1.25M HTTP requests/second, mostly empty.

**Long polling:** Client asks, server holds connection until there's an update. Better than polling but still a new connection per update cycle.

**WebSockets:** One persistent bidirectional connection. Server pushes updates whenever they exist. No repeated connection overhead. Only messages with actual updates are sent.

**Example:** Driver moves → location update hits Kafka → location service pushes new lat/lng over WebSocket to rider's app → map updates smoothly. No polling. No wasted requests.

| | Polling | Long Polling | WebSocket |
|---|---|---|---|
| Connection overhead | High (new HTTP per poll) | Medium | Low (one connection) |
| Latency | High | Medium | Low |
| Server load | High (empty responses) | Medium | Low |
| Best for | Admin dashboards | Occasional updates | Live location, chat, scores |

**When to use polling:** Simple admin dashboards where real-time isn't critical. Easier to implement and debug.

**When to use WebSockets:** Live location, chat, live sports scores, collaborative editing — frequent updates where latency matters.

---

### 15. Rate Limiting

Prevent a single client from sending too many requests and overwhelming the system.

**Algorithms:**

- **Token bucket:** Each client gets N tokens. Each request consumes one. Tokens refill at a fixed rate. Empty bucket = 429. Allows bursting up to N, then throttles. Example: 100 tokens, refill 10/sec — client can burst 100 then is limited to 10/sec.
- **Leaky bucket:** Requests enter a queue processed at fixed rate regardless of input. Smooths bursts. Excess overflows and is dropped.
- **Fixed window:** Count requests per time window (1000/min). Simple but edge case — 999 at 00:59 and 999 at 01:01 are both within limits but 1998 requests in 2 seconds.
- **Sliding window:** Counts in a rolling window. Solves the fixed window edge case. More accurate.

**Implementation:** Rate limit state stored in Redis (fast, shared across all server instances). Key: `rate_limit:{user_id}`, value: request count, TTL: window size.

**Example:** Rider app rate-limited to 10 ride requests/minute. If the app has a bug and hammers the matching endpoint, rate limiter returns 429 after the 10th request. Matching service protected.

---

### 16. Serialization & the Boundary Tax

> **Why this section exists:** almost every mock-interview walkthrough skips it — they say "service calls service" and "Spark reads the data" without ever naming the *cost at each boundary*. At scale that cost dominates, so naming it is a **senior differentiator**. This is the system-design face of [07's FIRST PRINCIPLE](../docs/07_spark_internals.md#the-first-principle--the-one-idea-behind-spark-mpp-and-scale): **compute is cheap; moving and re-encoding data across boundaries is the cost.**

**The tax:** every time data crosses a boundary — service↔service, language↔language, machine↔machine, disk↔memory — it gets **serialized, sent, deserialized**.

**Two distinct costs — don't conflate them:**
- **Network hop = latency (IO-wait).** The thread is *parked* on the wire, not burning CPU. Hide it with **async IO**; reduce it with fewer hops / batching / HTTP-2 multiplexing / co-location.
- **Ser/deser = throughput (CPU).** The one thing on the hot path that actually **blocks a core**. Since the *business* logic per request is usually trivial, **ser/deser is often the only real CPU cost** — which is why JSON→Protobuf matters so much. It's also how "**1M req/s on one box**" works: async hides the IO-wait, and per-request CPU (ser/deser) is kept tiny. Heavy JSON parsing pins the cores no matter how good the async is. **Two levers for two costs: async for latency, binary formats for throughput.**

Three levers a senior names:

- **Wire format — Protobuf/gRPC over JSON.** JSON is text: verbose on the wire and needs parsing into objects on every hop. **Protobuf** is compact binary with a schema (contract + evolution), decoded far faster; **gRPC** runs it over HTTP/2. At billions of internal calls/day this is the difference between feasible and not — it's why Uber/Google run gRPC+Protobuf internally, not REST/JSON. (Zero-copy formats **FlatBuffers/Cap'n Proto** go further — wire = memory layout, no parse — but that's SWE-infra depth, background only.)
- **Analytics engine boundary — Apache Arrow.** In Spark a **Python UDF** pickles data JVM→Python **row-by-row** (the classic slowdown); **Pandas/Arrow UDFs** ship **columnar Arrow batches** with near-zero-copy → 5–100× faster. Same standardized columnar layout everywhere = no transcoding. → [07 Topic 18](../docs/07_spark_internals.md#20-topic-18--udfs-python-vs-pandasarrow-vs-built-ins).
- **Bulk data movement — Arrow Flight over ODBC/JDBC.** Pulling a large analytics extract via **ODBC/JDBC** transcodes **row-at-a-time** with per-driver overhead. **Arrow Flight (SQL)** streams **columnar batches with no transcoding** → far higher throughput. The right answer to "how do you move 500GB from the warehouse to a feature store" is *not* "a JDBC loop."

**Worked example A — Uber ride request (real-time microservices).** Trace the packet: mobile → edge/TLS → API gateway → **service→service over gRPC/Protobuf** (not JSON) → **Kafka** (Avro/Protobuf-schema'd events, decoupling coordination) → geo lookup sharded by **H3 cell** (shard-locality avoids cross-node movement) → back. Compute in each service is trivial; the design is all about **making the boundaries cheap** (binary wire format, async queues, shard co-location).

**Worked example B — analytics event pipeline (DE-native, most common DE design round).** Same principle, DE stack: mobile SDK emits events → collector → **Kafka with a Protobuf/Avro schema** (compact wire + schema registry for evolution) → **Spark/Flink** processing (Arrow inside for any Python step) → **Parquet/Delta** lakehouse → BI/feature-store extract via **Arrow Flight, not a JDBC loop**. Every arrow is serialize→network→deserialize; the senior move is choosing the format at each hop so the tax stays small.

**Interview line:** *"At this traffic the compute per request is trivial — the cost is at the boundaries. So internally I'd use gRPC/Protobuf not JSON, Kafka to decouple, Arrow for the JVM↔Python hop in Spark, and Arrow Flight instead of JDBC for bulk extracts. Text formats and row-at-a-time serialization are what kill you at scale."*

---

## Scenarios

### System Design Scenario 1: URL Shortener

Design a URL shortening service like bit.ly.

- **Scale:** 100M URLs/month → 38 QPS writes. 10B redirects/month → 3,800 QPS reads. Read-heavy by 100x
- **Consistency:** Eventual consistency fine — new short URL taking 100ms to propagate globally is acceptable
- **Caching:** Short→long URL mapping cached in Redis with long TTL. Redirect hits Redis, never DB
- **Fault tolerance:** DB write fails → retry with exponential backoff + idempotency key (same long URL → same short code, no duplicates)
- **SPOF:** Single DB → primary + read replicas. Hash-based sharding on short code if write QPS grows
- **Observability:** Alarm on redirect latency > 200ms, error rate > 0.1%
- **Security:** Rate-limit URL creation per user, scan destination URLs against malware list, HTTPS only

---

### System Design Scenario 2: Ride-sharing App

Design the backend for a ride-sharing app — driver location updates, rider requests, and matching.

- **Scale:** 5M drivers x 1 update/4s = 1.25M writes/second. This is the dominant design constraint
- **Message queue:** Driver location → Kafka → consumer batch-writes to Redis geo-store. Absorbs write spike. DB never sees 1.25M writes/second
- **Geo-indexing:** Redis GEORADIUS finds all drivers within 2km of rider in <5ms. Naive SQL lat/lng range scan across 5M rows is too slow
- **WebSockets:** Driver location pushed to rider app over persistent WebSocket. Polling at this scale adds 1.25M wasted HTTP requests/second
- **Sharding:** Shard driver location store by `geo_region`. Drivers in Hyderabad co-located on one shard — nearby-driver queries stay within a single shard
- **Load balancing:** Matching service is stateless — 10 instances behind ALB, round-robin. Health checks remove failed instances automatically
- **Horizontal vs vertical:** Matching service → horizontal (stateless). Redis geo-store → vertical first, then Redis Cluster if needed
- **ACID:** Payment service must be ACID — driver payment, rider charge, and trip record commit atomically or all roll back
- **Consistency:** Location updates → eventual consistency fine (slightly stale map acceptable). Payment → strong consistency required
- **Fault tolerance:** Match request fails → exponential backoff retry. Payment fails → idempotency key prevents double charge. Failed messages → DLQ
- **Rate limiting:** Rider app rate-limited to 10 ride requests/minute (token bucket in Redis). Prevents buggy client from hammering matching service
- **Observability:** Alarm on match latency > 5s, payment error rate > 0.1%, driver location lag > 10s. Step Function catch → DLQ + SNS alert

---

## Sample Interview Questions

### Q1. You have 5M active drivers sending location updates every 4 seconds. Walk through your write path design from the driver app to the map.

Start with the math: 5M / 4 = 1.25M writes/second. No database handles 1.25M direct writes/second. The write path is: **Driver app → Kafka topic** (absorbs the spike; consumers read at their own pace) **→ Location consumer service** (batches updates) **→ Redis GEORADIUS store** (in-memory, ~100K ops/sec per node — use a Redis Cluster of ~13 nodes). Kafka retains messages so if the consumer crashes it resumes from offset. The Redis store holds only the latest location per driver (500MB total for 5M drivers at 100 bytes each) — no historical write needed. The DB never sees the raw 1.25M/sec.

---

### Q2. When do you choose sharding over adding read replicas? What problems does sharding introduce?

Read replicas solve **read** bottlenecks — all writes still go to a single primary. When the **write** load exceeds what one primary can handle (~10K writes/second for Postgres), that's when you shard. Sharding introduces: (1) **cross-shard queries** are expensive — any query without the shard key must fan out to all shards and merge; (2) **hot shards** if the key has skewed distribution — use consistent hashing; (3) **painful rebalancing** when adding shards; (4) **no cross-shard ACID** — you lose atomicity across shard boundaries. Design data access patterns to always include the shard key. Don't propose sharding for 38 QPS writes — it's over-engineering.

---

### Q3. Explain cache-aside vs write-through. When does each break down?

**Cache-aside:** App checks Redis → miss → read DB → write to Redis with TTL → return. Simple and lazy. Breaks down when: (1) a cache stampede hits after a cold start — many concurrent misses all hit the DB simultaneously; fix with a mutex or probabilistic early expiration. (2) TTL is too long — stale data accumulates. **Write-through:** Every DB write also updates the cache. Always fresh. Breaks down when: write latency matters (two writes per operation) and many cache entries are written but rarely read (wasted work). Default to cache-aside; use write-through only for data that is read immediately after every write (e.g. user profile after signup).

---

### Q4. A payment service receives a retry from the client after a network timeout. How do you ensure the user isn't charged twice?

Use an **idempotency key**. Before the first attempt, the client generates a unique key (e.g. `trip_id + user_id + timestamp`). It sends this key with every retry as a header. The payment service stores the key + result in Redis (or DB) on first successful processing. On retry, it detects the key already exists and returns the stored result instead of processing again. The key must be stored atomically with the payment record — use a DB transaction so there's no window where the payment commits but the key isn't stored. TTL the key long enough to cover all reasonable retry windows (e.g. 24 hours).

---

### Q5. A single-region Postgres DB is becoming a bottleneck. Walk through your scaling progression.

Step 1: **Vertical scale** — bigger instance, more RAM so the working set fits in memory, fewer disk reads. Step 2: **Read replicas** — route all read traffic to replicas, primary handles writes only. Step 3: **Caching** — put Redis in front for hot read paths (surge pricing, user profiles) so replicas don't see those requests at all. Step 4: **Connection pooling** (PgBouncer) — if connection count is the bottleneck, not throughput. Step 5: **Sharding** — only if write throughput on the primary is genuinely saturated after all above. Each step is meaningfully cheaper and simpler than the next, so don't jump to sharding prematurely.

---

### Q6. When do you use WebSockets vs polling for a live-updating UI? What's the cost of getting it wrong?

Use **WebSockets** when: updates are frequent (sub-second to a few seconds), low latency matters, and the server needs to push proactively (live driver location, chat, live scores). Use **polling** when: updates are infrequent, latency tolerance is high (>30s), and implementation simplicity is valued (admin dashboards). Getting it wrong: choosing polling for a live map with 5M riders polling every 4s = 1.25M HTTP requests/second, almost all returning empty — massive wasted capacity. Choosing WebSockets for a dashboard that refreshes once a minute means maintaining 5M persistent connections unnecessarily — WebSocket servers have connection-count limits and memory overhead per connection.

---

### Q7. How do you design a rate limiter that works across 20 horizontally-scaled API server instances?

Store rate limit state in **Redis**, not in-process memory. In-process counters are per-instance — a user who hits two different servers could send 2x the allowed requests. Redis is shared across all instances. Pattern: key = `rate_limit:{user_id}`, value = request count, TTL = window duration. On each request: `INCR rate_limit:{user_id}` — if it returns 1, also `EXPIRE rate_limit:{user_id} 60` (set TTL on first increment). If count > limit, return 429. Use the **token bucket** algorithm for endpoints that need to allow short bursts (e.g. 100-request burst, then 10/sec steady state). Use **sliding window** for stricter fairness — store timestamps in a sorted set, count entries in the last N seconds.

---

### Q8. A rider reports that the driver's location on the map is always 30 seconds stale. Walk through how you'd diagnose this end-to-end.

Check each hop in the write path. First, **driver app → Kafka**: is the app sending updates? Check Kafka consumer lag on the location topic — if lag is growing, the consumer is falling behind. Second, **Kafka → Redis consumer**: check consumer throughput — is it processing 1.25M/sec or is it CPU/network bound? Check DLQ for failed messages. Third, **Redis write**: check Redis latency and memory — if Redis is evicting keys or under memory pressure, writes may be slow. Fourth, **WebSocket push**: is the location service reading from Redis and pushing to WebSocket connections? Check WebSocket server CPU and connection count. Add **p99 latency metrics** at each hop so you can pinpoint the slow segment from a dashboard without manual investigation next time.

---

### Q9. How do you handle a hot shard in a sharded database?

A hot shard happens when one shard key value gets disproportionate traffic — e.g. a celebrity user whose `user_id` lands on Shard 2, and all their followers' requests hit Shard 2. Fixes: (1) **Consistent hashing** with virtual nodes — spread load more evenly rather than simple modulo. (2) **Shard key redesign** — compound key (e.g. `user_id + date`) distributes writes across time. (3) **Application-level caching** — put Redis in front of the hot shard so most reads never hit it. (4) **Sub-sharding** — split the hot shard into two and rebalance just that shard's data. The best long-term fix is choosing a shard key with high cardinality and uniform distribution from the start.

---

### Q10. You're designing a new microservice. What security controls do you put in place before it goes to production?

Four layers. (1) **AuthN at the gateway**: all inbound requests carry a JWT or API key; the API gateway validates and rejects before routing. (2) **AuthZ via IAM role**: the service runs with its own IAM role that grants least-privilege — e.g. read/write to its own DB, no access to other services' DBs. (3) **Encryption**: data encrypted at rest (S3 SSE-KMS or RDS encryption) and in transit (TLS 1.2+, no plain HTTP between services). (4) **Rate limiting**: endpoint-level rate limiting in Redis to protect against abuse or buggy clients. In the interview, add: "I'd also add VPC isolation — the service is not publicly accessible, only reachable from within the VPC." One sentence per layer is enough unless asked to go deeper.
