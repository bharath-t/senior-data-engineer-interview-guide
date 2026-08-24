# 14 — AWS Refresher: Overlooked Details That Prove Hands-On Use

**How to use this doc:** Skim the keyword table first. Then drill each service section for the gotchas. Use Rapid-fire Q&A at the end to self-test before interviews.

---

## Table of Contents

1. [Keywords — Quick Reference](#keywords--quick-reference)
2. [S3](#s3)
3. [DynamoDB](#dynamodb)
4. [Redshift](#redshift)
5. [Aurora Postgres](#aurora-postgres)
6. [Lambda](#lambda)
7. [EMR](#emr)
8. [ECS (Fargate)](#ecs-fargate)
9. [Glue](#glue)
10. [Step Functions](#step-functions)
11. [MWAA / Airflow](#mwaa--airflow)
12. [Kinesis Data Streams](#kinesis-data-streams)
13. [Kinesis Data Firehose](#kinesis-data-firehose)
14. [SNS](#sns)
15. [SQS](#sqs)
16. [EventBridge](#eventbridge)
17. [Lake Formation](#lake-formation)
18. [Cognito](#cognito)
19. [API Gateway](#api-gateway)
20. [SageMaker](#sagemaker)
21. [CloudFormation / CDK](#cloudformation--cdk)
22. [IAM](#iam)
23. [CloudWatch](#cloudwatch)
24. [VPC](#vpc)
25. [Rapid-fire Q&A](#rapid-fire-qa)

---

## Keywords — Quick Reference

| Term | One-line definition |
|---|---|
| **DISTKEY** | Redshift column that controls which node stores a row; bad choice → skew |
| **SORTKEY** | Redshift column(s) sorted on disk; enables block-skipping during scans |
| **GSI** | DynamoDB Global Secondary Index — own capacity, no size cap, eventually consistent |
| **LSI** | DynamoDB Local Secondary Index — shares table capacity, 10 GB cap per partition |
| **RCU / WCU** | DynamoDB read/write capacity units; eventually-consistent read = ½ RCU |
| **Enhanced fan-out** | Kinesis: dedicated 2 MB/s per consumer via HTTP/2 SubscribeToShard |
| **Visibility timeout** | SQS: window where a received message is hidden from other consumers (default 30 s) |
| **ResultPath** | Step Functions: where to put the task result inside the current state's JSON |
| **OutputPath** | Step Functions: what slice of the (post-ResultPath) JSON to pass downstream |
| **ResultSelector** | Step Functions: reshapes the raw task result *before* ResultPath is applied |
| **Secrets Manager backend** | MWAA: config that routes Connections/Variables lookups to Secrets Manager |
| **Glue bookmark** | High-water mark by file timestamp/path; failed run does NOT advance it |
| **Enhanced fan-out** | Kinesis dedicated 2 MB/s per registered consumer; uses push model |
| **SNS filter scope** | Default filters on `MessageAttributes`; opt-in to filter on `MessageBody` |
| **DLQ** | Dead-letter queue: receives messages/events that fail after max retries |
| **Lake Formation column grant** | RDBMS-style permission on a single column; finer than table-level IAM |
| **PITR** | Aurora Point-in-Time Recovery; 1-second precision |
| **NAT Gateway** | VPC component in a public subnet; provides outbound internet for private subnets |
| **Gateway Endpoint** | Free VPC route-table entry for S3 / DynamoDB; no ENI, no SG |
| **Interface Endpoint** | VPC ENI with a private IP; carries traffic for most other AWS services |
| **Permission boundary** | IAM cap on max permissions; effective = intersection with identity policy |
| **SCP / RCP** | Service Control Policy / Resource Control Policy; org-level guardrails |
| **Tungsten** | Spark's off-heap binary format + whole-stage codegen for CPU efficiency |
| **AQE** | Spark Adaptive Query Execution: coalesces shuffle partitions + handles skew at runtime |

---

## S3

**What it is / how he used it:** Object store used as data lake landing zone, intermediate Spark storage, and Redshift Spectrum source across every project (yuno, daxter, rave, apollo).

> 💸 **Cheap to try:** create a bucket, upload Parquet, query it from Athena — storage is ~$0 at toy scale, Athena ~$5/TB scanned (pennies). The foundation under every AWS lab here.

- Objects < 128 KB are skipped by lifecycle transition rules — they stay in Standard. Aggregate small files before relying on lifecycle to tier them.
- Use `NoncurrentVersionTransition` (not `Transition`) to move old object versions to cheaper storage classes.
- Lifecycle rules are **not replicated** by Cross-Region Replication (CRR). You must set them independently on the destination bucket.
- Minimum ages before a transition is allowed: Standard-IA → 30 days; Glacier Instant/Flexible → 90 days; Glacier Deep Archive → 180 days.
- Multipart upload is recommended above 100 MB; required above 5 GB. Incomplete multipart uploads accumulate cost — add a lifecycle rule to abort them (`AbortIncompleteMultipartUpload`).
- S3 Event Notifications → SNS/SQS/Lambda trigger per-object. EventBridge integration gives richer filtering (prefix, suffix, event type) via a single rule.
- Strong consistency (since December 2020) — GET after PUT is always consistent. No eventual-consistency caveats for new or overwritten objects.

**In interviews:** If asked about cost optimisation, lead with: small-file consolidation, lifecycle tiers, and Parquet + partitioning before Spectrum query costs.

---

## DynamoDB

**What it is / how he used it:** Key-value / document store used in yuno (session/event state) and purchase-register (idempotency keys).

> 💸 **Cheap to try:** on-demand capacity bills per request — a few thousand reads/writes is a fraction of a cent. Good for feeling out partition-key design and idempotency-key patterns for real.

- Hard partition limits: **3,000 RCU / 1,000 WCU** and **10 GB** per partition key value. Hot partitions hit these, not the table limit.
- **GSI:** own provisioned capacity (or on-demand), no 10 GB per-key cap, eventually consistent reads only, sparse index supported.
- **LSI:** shares table's read/write capacity, **10 GB cap** per partition key value (same as base table partition), must be defined at table creation — cannot add later.
- LSI writes are billed through the base table capacity; GSI writes consume GSI capacity.
- On-demand mode needs no capacity planning: a table instantly serves up to **2× its previous peak** traffic, and the peak ratchets up automatically as load grows (so brand-new tables handle a few thousand ops/s out of the box).
- Eventually-consistent read = **½ RCU** per 4 KB; strongly-consistent read = 1 RCU per 4 KB.
- `TransactWriteItems` (up to 25 items) uses 2× WCU per item — factor this in for high-throughput flows.
- `ConditionExpression` on PutItem/UpdateItem is the idempotency pattern: write only if `attribute_not_exists(pk)`.

**In interviews:** Know the partition hot-spot problem and the GSI/LSI capacity difference cold. "We used a condition expression on put to enforce exactly-once writes in purchase-register" lands well.

---

## Redshift

**What it is / how he used it:** Columnar MPP warehouse used in daxter and docket; Spectrum used to query raw S3 from Redshift without loading.

> ⚠️ **Not cheap to idle:** provisioned clusters bill hourly; even Redshift Serverless has a minimum. For cheap SQL-on-S3 practice prefer **Athena** instead.

- **DISTKEY** drives which node stores a row. Low-cardinality column → most rows on one node → skew → slow joins. Choose a high-cardinality column you often join on.
- **SORTKEY types:** `COMPOUND` (default) — sorts left to right, best for range filters on leading col. `INTERLEAVED` — treats each sort col equally for multi-column filters, but vacuum is very slow; avoid for large tables.
- `VACUUM` is **not automatic** (unlike Postgres). Run `VACUUM SORT ONLY` / `VACUUM DELETE ONLY` as needed; `ANALYZE` updates statistics.
- Join redistribution happens when the two joined tables have different DISTKEYs or DISTSTYLE ALL — Redshift moves data across nodes to co-locate rows. This is expensive if both tables are large.
- **Redshift Spectrum** is billed at **$5 per TB scanned**. Parquet (columnar) + partition pruning can cut scanned bytes by 90%+.
- ATO (Automatic Table Optimization) re-evaluates DISTKEY/SORTKEY recommendations based on query patterns — enabled by default in RA3 clusters.
- `COPY` from S3 is the fastest load path; uses parallel manifest files for best throughput. `INSERT INTO ... SELECT` from Spectrum is valid for incremental loads.
- Concurrency scaling automatically adds transient clusters for read bursts; costs extra (after 1 free hour/day per cluster).
- **Durability ("3 copies"):** on classic DC2/DS2 nodes Redshift keeps the **primary block + a mirror replica on a different node** (survives a node failure) **and continuously backs up to S3** async → effectively 3 copies. On **RA3** nodes this changes: **Redshift Managed Storage (RMS)** makes S3 the durable primary and local SSD just a cache — so the "mirror on another node" model is the *classic-node* story; don't claim it for RA3.
- **This is the distributed-systems principle again** ([07 First Principle](07_spark_internals.md)): a bad DISTKEY forces **join redistribution** (rows moved across nodes to co-locate) — the network cost, not the compute, is what makes the join slow.

**In interviews:** "Redshift doesn't auto-vacuum; we had a scheduled maintenance window for VACUUM DELETE ONLY after large deletes to keep performance stable."

### Redshift ↔ Snowflake (for "Snowflake mentioned in the JD")

> **The honest framing:** I've worked deeply with **Redshift, not Snowflake directly.** But both are cloud **MPP columnar warehouses**, so the fundamentals transfer — MPP, columnar storage, SQL, warehouse sizing, workload management. The differences below are what I'd ramp on. Never claim Snowflake hands-on you don't have; a short deep-dive would expose it. Do show you understand the *delta* — that turns "gap" into "one week of ramp."

| Dimension | Redshift | Snowflake |
|---|---|---|
| **Storage ↔ compute** | Coupled on older nodes; **RA3** decouples via managed storage. You still size the cluster. | **Fully separated** — storage is one pool, compute is independent **virtual warehouses** you spin up/down/resize per workload. |
| **Data distribution** | *You* tune **DISTKEY / SORTKEY / DISTSTYLE**; wrong choice → skew/redistribution. | **Micro-partitions** (auto, ~16MB immutable) + **automatic clustering**; no distkeys. Optional **cluster key** for very large tables. |
| **Concurrency** | Concurrency scaling adds transient clusters (costs extra after free hour). | Spin up **multiple warehouses** on the same data; **multi-cluster** auto-scales out for concurrency. |
| **Maintenance** | Manual **VACUUM** / ANALYZE; ATO advises keys. | No vacuum — micro-partitions + auto-clustering are managed. |
| **Billing** | Per-hour provisioned (or Serverless RPU); idle still costs. | **Per-second** warehouse compute + separate storage; **auto-suspend/resume** → pay only while querying. |
| **Time travel / clone** | Snapshots; no zero-copy clone. | **Time Travel** (query/restore up to 90d) + **zero-copy cloning** (instant, no data copy). |
| **Semi-structured** | SUPER type + PartiQL. | **VARIANT** type, very strong JSON handling. |
| **Lake query** | **Spectrum** ($5/TB scanned) reads S3. | **External tables** / Iceberg tables read object storage. |
| **Ecosystem** | AWS-native (S3, Glue, IAM). | Cloud-agnostic (AWS/Azure/GCP); Snowflake Marketplace/data sharing. |

- **Two-sentence "what's different" answer:** *"Snowflake separates storage from compute completely — independent virtual warehouses per workload with per-second billing and auto-suspend — and it hides the physical tuning Redshift makes you do: no distkeys/sortkeys/vacuum, just auto micro-partitions. The tradeoffs I already know from Redshift — columnar, MPP, avoiding data movement on joins — still apply."*
- **When each fits:** Redshift when you're all-in on AWS and want tight S3/Glue/IAM integration; Snowflake when you want zero infra tuning, elastic per-workload compute, cross-cloud, or heavy data sharing.
- **vs Databricks** (if it also comes up): Snowflake = warehouse-first (closed storage, SQL/BI); Databricks = lakehouse-first (open Delta, Spark+ML+SQL). See [15 Databricks Platform](15_databricks_platform.md).

---

## Aurora Postgres

**What it is / how he used it:** Primary OLTP + analytics DB for apollo (200+ dbt models), also used in dejavu.

> ⚠️ **Not cheap to idle:** Aurora Serverless v2 bills a minimum 0.5 ACU while the instance exists — pause/delete after testing. For local SQL practice use the Postgres in `hands_on/sql`.

- **Failover order:** promotes the read replica with the lowest failover tier number (set per replica). Within the same tier, Aurora picks the one with least lag.
- `ReplicaLag` CloudWatch metric measures page-cache lag between writer and reader — not purely replication lag. Expect transient spikes during DDL.
- **PITR (Point-in-Time Recovery):** 1-second precision, within your backup retention window (1–35 days). Restores to a new cluster — does not overwrite existing.
- Backup retention window: 0 (disables automated backups) to **35 days**. Setting to 0 deletes all automated snapshots.
- Aurora Serverless v2 scales in 0.5 ACU increments, min 0.5 ACU — very different from v1 (which cold-started). Connection pooling (RDS Proxy) still recommended for Lambda → Aurora paths.
- `max_connections` on Aurora Postgres is derived from instance memory: `LEAST({DBInstanceClassMemory/9531392}, 5000)`. Scale the instance class to raise connection limits, or use RDS Proxy.

**In interviews:** For apollo, mention dbt + Aurora Postgres + Step Functions orchestration. "We ran 200+ dbt models orchestrated by Step Functions; Aurora handled both transactional writes and the dbt target schema."

---

## Lambda

**What it is / how he used it:** Event-driven compute for rave ingest (Node.js, architecture level only), data transformations, and Glue job triggers.

> 💸 **Cheap to try:** free tier is 1M requests + 400k GB-s/month — effectively free. Wire SQS → Lambda → S3 to see the batch-window-fires-on-one-event behavior (doc 17) live.

- Hard timeout cap: **15 minutes**. Design long jobs as Step Functions tasks or Glue jobs, not Lambda.
- Payload limits: **6 MB** synchronous invoke; **256 KB** asynchronous invoke (Event). Use S3 or SQS as a buffer for larger payloads.
- `/tmp` ephemeral storage: default 512 MB, configurable up to **10 GB** (set `EphemeralStorage.Size` in the function config).
- Default account concurrency: **1,000**. Burst: **500 new instances per 10 seconds** after the initial burst allowance. Reserved concurrency caps a function's share.
- Memory ↔ CPU: **1,769 MB = 1 vCPU**. Doubling memory roughly doubles CPU. For CPU-bound tasks, over-provision memory to get more vCPU.
- Deployment package: **250 MB unzipped** (50 MB zipped). Use Lambda Layers for large dependencies (e.g., pandas, PyArrow). Container images up to 10 GB.
- Cold start factors: runtime (Python faster than Java), VPC (adds ENI attachment time), package size. Provisioned Concurrency eliminates cold starts at a cost.
- SnapStart (Java only) pre-initialises the execution environment snapshot — not applicable for Python functions.
- **Event-source-mapping batching (SQS/Kinesis → Lambda):** you tune `BatchSize`, `MaximumBatchingWindowInSeconds` (max **300 s** / 5 min), and payload size to control how events accumulate before an invoke. Gotcha: even if only **one** event arrives, Lambda still fires once the batching window elapses — you don't get to defer indefinitely waiting for a full batch.

**In interviews:** "Lambda has a 15-minute cap so we used Glue for heavy ETL and Lambda only for lightweight fan-out or trigger logic."

---

## EMR

**What it is / how he used it:** Managed Spark/Hadoop cluster used for large-scale PySpark jobs in yuno and daxter.

> ⚠️ **Not cheap to idle:** a provisioned cluster bills per hour even when idle. If you must test Spark-on-AWS, use **EMR Serverless** (pay-per-use) and stop it; for free Spark practice use `hands_on/spark`.

- **Instance fleets:** up to **15 instance types per fleet** (raised from the old limit of 5) — lets you diversify Spot across many types to reduce interruptions.
- Spot bid strategy: `price-capacity-optimized` (recommended) balances price and availability pool depth. Old `lowest-price` can get interrupted more often.
- **Core nodes:** run HDFS DataNode + task; typically on-demand (losing a core node can corrupt HDFS).
- **Task nodes:** run tasks only, no HDFS; safe to use 100% Spot. Scale task nodes to 0 when idle.
- EMR on EKS (EMR Containers) runs Spark on EKS pods — no cluster to manage; good for short-lived jobs.
- `spark.sql.shuffle.partitions` defaults to **200** — tune for your cluster size (rule of thumb: 2–4× number of total cores).
- Instance store (NVMe) nodes (r5d, i3, etc.) give faster local disk for shuffle spill vs EBS.

---

## ECS (Fargate)

**What it is / how he used it:** Container orchestration used for microservices and batch ELT tasks; Fargate removes the need to manage EC2 instances.

- CPU units: **1,024 = 1 vCPU**. Memory in MiB. Both are required at the task-definition level for Fargate (container-level is advisory only).
- If placement constraints are unmet (e.g., no instance with required attribute), the task stays **PENDING** indefinitely — no automatic error escalation.
- Fargate task networking: `awsvpc` mode only. Each task gets its own ENI + private IP. Security groups apply at the ENI (task) level.
- Task IAM role vs Execution role: **task role** = what your app code can call. **Execution role** = what ECS agent uses to pull images + write CloudWatch logs.
- ECS Exec (`aws ecs execute-command`) lets you shell into a running container for debugging. Requires `ssmmessages:*` on the execution role.
- Service auto-scaling uses Application Auto Scaling (same API as other services) — target tracking on CPU/memory or custom metrics.

---

## Glue

**What it is / how he used it:** Serverless ETL service; used for crawling raw S3 data and running PySpark jobs in yuno/daxter without managing EMR clusters for smaller jobs.

> 💸 **Cheap to try:** the Glue **Data Catalog** is free (first 1M objects); a small Glue ETL job runs ~$0.02–0.05. This is the engine behind the Hudi lab (`hands_on/aws_hudi/`).

- **Job bookmarks** track progress by file last-modified timestamp and path. A **failed run does NOT advance** the bookmark — only successful completion does.
- Incremental crawls only **add new partitions** to the catalog. They do not detect schema changes or deleted partitions. Run a full crawl or use `MSCK REPAIR TABLE` after deletes.
- Classifiers are evaluated in priority order (lower number = higher priority). Custom classifiers (grok, JSON path, XML, CSV) run before built-in ones.
- Glue DPU: 1 DPU = 4 vCPU + 16 GB memory. G.1X worker = 1 DPU, G.2X = 2 DPU. Tune `NumberOfWorkers` and worker type for your job.
- Glue Catalog is a Hive Metastore-compatible API — Athena, EMR, Redshift Spectrum, and Lake Formation all use it as the shared catalog.
- `job.init()` / `job.commit()` are required in bookmark-enabled jobs. Missing `job.commit()` means the bookmark never advances even on success.

**In interviews:** "Glue bookmark only commits on success — so partial failures don't skip data, but you also don't reprocess anything that already succeeded."

---

## Step Functions

**What it is / how he used it:** Workflow orchestrator used in apollo (dbt model orchestration, 200+ steps) and purchase-register (saga pattern for payment flows).

> 💸 **Cheap to try:** Standard workflows give 4,000 free state transitions/month — build a real retry/catch → DLQ flow for $0.

### Output processing order — get this exactly right

```
Raw task result
      ↓  ResultSelector   (reshape: pick/rename keys from raw result)
      ↓  ResultPath       (where to write the (reshaped) result into input JSON)
      ↓  OutputPath       (slice: what to pass to the next state)
```

- **`ResultSelector`** — optional; applied first. Transforms the raw task/resource result before it is placed anywhere. Use JSONPath with `.$` suffix for dynamic values.
- **`ResultPath`** — where in the *current input* the result is stored. Default: `"$"` replaces the entire input. Set to `null` → input passes through unchanged (result discarded). Set to `"$.taskResult"` → result is merged in at that key.
- **`OutputPath`** — filters the final state output after ResultPath is applied. Default: `"$"` (whole thing passes). Set to `"$.taskResult"` to forward only the task result.
- **`Parameters`** — constructs a new input *before* the task runs (input shaping). Newer and more flexible than using `InputPath` alone.
- **`InputPath`** — selects a slice of the incoming JSON to pass as input to the task. Default `"$"`.
- JSONPath in Step Functions supports dot notation and bracket notation only — no filter expressions, no arithmetic, no function calls.
- Express Workflows: max 5 minutes, at-least-once, async or sync. Standard Workflows: max 1 year, exactly-once, always async.
- State machine execution history: Standard stores all events (queryable). Express logs to CloudWatch only.

**In interviews:** Draw the `ResultSelector → ResultPath → OutputPath` pipeline on a whiteboard. Interviewers who've used Step Functions will nod immediately.

---

## MWAA / Airflow

**What it is / how he used it:** Managed Airflow used for orchestrating ETL pipelines; Connections and Variables stored securely in Secrets Manager.

> ⚠️ **Not cheap to idle:** MWAA bills ~$0.49/hour for the environment even when idle (~$350/month). Use the **local** `hands_on/airflow` docker lab instead.

### Where credentials live — exact paths

| What | Secrets Manager key pattern |
|---|---|
| Airflow Connection | `airflow/connections/{conn_id}` |
| Airflow Variable | `airflow/variables/{var_name}` |

### Config keys in `airflow.cfg` / MWAA environment config

```ini
[secrets]
backend = airflow.providers.amazon.aws.secrets.secrets_manager.SecretsManagerBackend
backend_kwargs = {"connections_prefix": "airflow/connections", "variables_prefix": "airflow/variables"}
```

- The **execution role** of the MWAA environment must have `secretsmanager:GetSecretValue` on the relevant secret ARNs (or a wildcard path).
- Connection value stored as a **URI string** (e.g., `postgresql://user:pass@host:5432/db`) or as a JSON object with keys `conn_type`, `host`, `login`, `password`, `port`, `schema`.
- MWAA environment versions are pinned (e.g., `2.8.1`). Upgrading requires creating a new environment — not an in-place upgrade.
- DAG processing logs and task logs go to CloudWatch; S3 bucket stores DAG files. MWAA polls the S3 bucket for DAG changes (sync delay up to ~30 s).
- `requirements.txt` is installed at environment creation/update — changes trigger an environment update (takes minutes). Pin versions to avoid surprises.

**In interviews:** "Connections are never in plaintext in our MWAA config — they live in Secrets Manager at `airflow/connections/{id}` and MWAA resolves them via the SecretsManagerBackend."

---

## Kinesis Data Streams

**What it is / how he used it:** Real-time streaming ingest in rave (clickstream events from Node.js producers).

> 💸 **Cheap to try:** ~$0.015/shard-hour — a 1-shard stream for an hour is ~1.5 cents. Bills while running, so delete the stream when done.

- **Shard capacity:** 1 MB/s or 1,000 records/s **ingest**; 2 MB/s **read** (shared across all standard consumers on that shard).
- **Enhanced fan-out:** registers a consumer with `RegisterStreamConsumer`. Each registered consumer gets its own dedicated **2 MB/s per shard** via `SubscribeToShard` (HTTP/2 push). Billed separately.
- **Retention:** default **24 hours**, extendable to **365 days** (`IncreaseStreamRetentionPeriod`). Extended retention has a cost.
- **Iterator types:** `TRIM_HORIZON` (oldest available), `LATEST` (new records only), `AT_TIMESTAMP` (from a specific time), `AT_SEQUENCE_NUMBER` / `AFTER_SEQUENCE_NUMBER`.
- **Partition key** determines shard assignment (MD5 hash). Same partition key → same shard → ordering guaranteed within that shard.
- `PutRecords` sends up to 500 records per batch or 5 MB — partial failure returns failed records with error codes; retry those.
- KCL (Kinesis Client Library) handles checkpointing to DynamoDB, shard discovery, and rebalancing across consumer instances.
- **Kinesis Data Streams vs Kafka:** choose Kinesis only if you're heavily invested in AWS and want managed/less-ops. Kafka is open source, usually **cheaper at high scale**, and supports **infinite retention** — Kinesis retention caps at **365 days**. Both pair with Spark Structured Streaming / Flink for processing.

**In interviews:** "We used enhanced fan-out so two independent consumers (stream processor + audit logger) each got their own 2 MB/s without competing."

---

## Kinesis Data Firehose

**What it is / how he used it:** Fully managed delivery stream that reads records and dumps them to a destination (S3, Redshift, OpenSearch, Splunk) with no consumer code to run.

> 💸 **Cheap to try:** pay-per-GB ingested, no idle cost — push a few MB and watch the internal buffer flush to S3 by size/time for real (doc 17 ingestion ladder).

- Use it when you **just want to land data in S3 as fast as possible** with minimal effort — Firehose owns the **internal buffer** and flushes by **buffer size (1–128 MB)** or **buffer interval (60–900 s)**, whichever hits first. You don't hand-manage batching the way you do with SQS + Lambda.
- Near-zero ops, but it is delivery-focused: only light transforms (optional Lambda transform, format conversion to Parquet/ORC, dynamic partitioning). For real enrichment/joins/windowing use a stream processor instead.
- Can source directly from a Kinesis Data Stream, or be written to via the `PutRecord` / `PutRecordBatch` API.
- Not for sub-second latency — minimum buffering interval is 60 s, so it's near-real-time, not real-time.

**In interviews:** "If the requirement is just raw events landed in S3 cheaply, Firehose — it buffers internally and flushes on size or time, so there's no sizing logic to write. The moment we need enrichment or sub-second latency, that's Kafka/Kinesis + Structured Streaming or Flink instead."

---

## SNS

**What it is / how he used it:** Pub/sub messaging; used as fan-out layer between S3 events and multiple downstream SQS queues.

> 💸 **Cheap to try:** first 1M publishes/month free — stand up a fan-out to two SQS queues for $0.

- **Filter policy scope — default is `MessageAttributes`**, not message body. To filter on JSON body fields you must explicitly set the subscription attribute `FilterPolicyScope` to `MessageBody` (available since 2023).
- Filter policy changes take **~15 minutes** to fully propagate across SNS infrastructure.
- Max message size: **256 KB**. For large payloads use "claim check" pattern: store payload in S3, send S3 key in the SNS message.
- **FIFO topics** (`<name>.fifo`) can only fan out to **FIFO SQS queues**. Standard topics fan out to standard SQS, Lambda, HTTP, email, etc.
- SNS → SQS delivery is at-least-once. The SQS queue must have a resource policy allowing SNS to `sqs:SendMessage`.
- Dead-letter queue on a subscription captures messages SNS failed to deliver to that endpoint. Set it on each subscription independently.

---

## SQS

**What it is / how he used it:** Decoupling buffer between Lambda/ECS producers and consumers; used in rave and purchase-register.

> 💸 **Cheap to try:** first 1M requests/month free — pair with Lambda to see visibility timeout, DLQ, and batching behavior hands-on.

- **Visibility timeout:** default **30 seconds**, range 0 – 12 hours. If a consumer doesn't delete the message within this window, it reappears for other consumers.
- `ReceiveMessage` returns up to **10 messages** per call. Batch deletes with `DeleteMessageBatch` (up to 10).
- **Long polling:** set `WaitTimeSeconds` 1–20 seconds to reduce empty receives and cost. Default 0 = short polling.
- **FIFO queue limits:** 3,000 messages/s with batching (10 per batch), 300 messages/s without. Max **20,000 in-flight** (received but not deleted) messages.
- **Retention:** default **4 days**, configurable 1 minute – 14 days (`MessageRetentionPeriod`).
- **DLQ:** the DLQ type must match the source queue type (Standard → Standard DLQ; FIFO → FIFO DLQ).
- `ApproximateNumberOfMessagesNotVisible` = in-flight count; useful metric to detect consumer lag.
- Message deduplication in FIFO: content-based (SHA-256 hash of body) or explicit `MessageDeduplicationId`. Dedup window = 5 minutes.

**In interviews:** "We set visibility timeout to 3× the max processing time so a slow consumer doesn't cause duplicate processing."

---

## EventBridge

**What it is / how he used it:** Event bus + scheduler; used to trigger Step Functions executions and Lambda functions from S3/Glue/custom events.

> 💸 **Cheap to try:** custom-bus events are ~$1/million — build an S3/Glue → rule → Step Functions trigger for cents.

- **DLQ for a rule target must be a standard SQS queue** — not FIFO. EventBridge writes a structured failure message with `error-code`, `error-message`, `retry-attempts`, `rule`, and `target-arn` fields.
- Max event size: **256 KB**. If a Glue or Step Functions result is larger, write it to S3 and pass the S3 key in the event.
- **Configurable retries:** each target has a retry policy — max event age (1 second – 24 hours) and max retry attempts (0–185). Failures beyond the window go to DLQ.
- EventBridge Scheduler (different from rules) supports one-time and recurring schedules with timezone support and flexible time windows.
- **Custom buses** isolate domains. Cross-account event sending requires a resource-based policy on the destination bus.
- EventBridge Pipes: source (SQS/Kinesis/DynamoDB Streams) → optional filter → optional enrichment (Lambda/Step Functions) → target. A clean alternative to glue Lambda.

---

## Lake Formation

**What it is / how he used it:** Centralised data access control layer on top of Glue Catalog; used in daxter to restrict column-level access.

- Permission hierarchy: Catalog → Database → Table → Column → Row/Cell filter. Each level is explicit — no implicit inheritance from above by default.
- **Data location permission** is separate from catalog permissions. You must grant `DATA_LOCATION_ACCESS` on the S3 path in addition to table grants.
- Lake Formation administrator role has implicit permissions. All other principals need explicit grants, even if they have S3 IAM permissions — LF can "override" raw S3 access when `LakeFormationDataAccessEnabled` is on.
- **Column-level security:** grant `SELECT` with a column list to restrict columns. Row-level security via cell filters (`CreateDataCellsFilter`).
- Cross-account sharing: grant to the external account as principal; the recipient account then grants to its IAM roles.
- Glue crawlers and ETL jobs need both catalog grants and `DESCRIBE` or `SELECT` grants to access tables via LF.

---

## Cognito

**What it is / how he used it:** User auth for rave API Gateway + frontend; user pools for sign-in, identity pools for AWS credential vending.

- **ID token** — contains identity claims (email, name, `sub`, `custom:*`). Your app backend uses this to identify the user.
- **Access token** — contains OAuth2 scopes and groups. API Gateway authorisers use this to enforce permissions. Does not contain identity claims by default.
- **Refresh token** — default expiry 30 days; use it to get new ID + access tokens without re-login.
- **Pre-Token Generation Lambda trigger** — the only hook that lets you add or suppress claims before tokens are issued. Use it to inject custom claims (e.g., tenant ID, roles from your own DB).
- **Custom attributes** are always prefixed `custom:` in the token (e.g., `custom:tenant_id`) and are always **strings**. No int/bool type — cast in your app logic.
- Custom attributes must be declared at user pool creation or added later (cannot remove once added). Mark `Mutable: false` if they should not be changed post-sign-up.
- Identity pool (Federated Identities) maps Cognito User Pool tokens to IAM roles via authenticated/unauthenticated role mappings. The vended STS credentials expire in 1 hour by default.

---

## API Gateway

**What it is / how he used it:** REST/HTTP API front door for rave ingest endpoints and internal microservices.

- **Throttling defaults (REST API):** 10,000 requests/s per account per region + 5,000 burst (token bucket). These are soft limits — can be raised.
- Per-stage and per-method throttling overrides the account defaults. Lower limits protect backend services from specific noisy endpoints.
- **Usage plans + API keys** return HTTP **429 (Too Many Requests)** when limits are exceeded. Usage plans apply to API key holders.
- **Authorizer types:** IAM (SigV4), Cognito User Pool (JWT), Lambda (custom logic), API key (simple, not auth-grade). Cognito authorizer validates the JWT and injects claims.
- **Stage variables** are key-value pairs per stage — use them to parameterise Lambda ARNs, backend URLs, etc. Accessed as `${stageVariables.varName}` in integration URIs.
- HTTP APIs (v2) are cheaper and lower-latency than REST APIs (v1) but lack some features: no usage plans, no request/response mapping templates, no WAF integration directly.
- Lambda integration timeout: max **29 seconds** for REST APIs (sync) — hard limit, cannot increase. Design async flows for longer operations.

---

## SageMaker

**What it is / how he used it:** ML training + hosting; used for model training pipelines connected to the data lake in yuno.

- **Hyperparameter tuning job strategies:** `Bayesian` (default — uses a surrogate model, efficient), `Grid` (exhaustive, only useful with small discrete spaces), `Hyperband` (early stopping for iterative algorithms like neural nets).
- Training job metrics are automatically emitted to **CloudWatch** via a regex pattern defined in the estimator's `metric_definitions`. No manual instrumentation needed.
- Training container logs go to `/aws/sagemaker/TrainingJobs` log group in CloudWatch.
- SageMaker Pipelines (built-in MLOps orchestrator) uses a DAG of steps; integrates with Step Functions for external orchestration triggers.
- Spot training (`use_spot_instances=True`) can cut training cost 60–90%; requires checkpointing so interrupted jobs can resume.
- Model registry: register a `ModelPackage` with a status (`Approved`/`Rejected`/`PendingManualApproval`). Deployment pipelines gate on `Approved` status.

---

## CloudFormation / CDK

**What it is / how he used it:** Infrastructure-as-code; CDK (Python) used for deploying Glue jobs, Lambda functions, ECS services, and Step Functions state machines.

- **Parameter constraints (CloudFormation):** `MinLength`/`MaxLength` for strings; `MinValue`/`MaxValue` for numbers; `AllowedValues` for enums; `AllowedPattern` for regex. Validate at deploy time, not runtime.
- **Intrinsic functions you must know:** `Ref` (parameter/resource ID), `Fn::GetAtt` (attribute of a resource), `Fn::Sub` (string interpolation), `Fn::If` / `Fn::Equals` (conditions), `Fn::Join`, `Fn::Select`.
- **CDK `synth`** outputs CloudFormation templates to `cdk.out/`. Always synth locally before deploying — catches type errors and missing env context.
- CDK `Aspects` run post-synth on the construct tree — good for org-wide policy enforcement (e.g., tagging all resources, blocking public S3 buckets).
- **CDK bootstrap** (`cdk bootstrap`) creates the CDKToolkit stack in each account/region — an S3 bucket + ECR repo for assets. Required once per account/region.
- Stack update policy: use `DeletionPolicy: Retain` on stateful resources (RDS, S3) so a `cdk destroy` doesn't nuke your data.
- CloudFormation change sets let you preview what will change before applying — use them in CI/CD pipelines.

---

## IAM

**What it is / how he used it:** AWS identity and permission system; central to every service integration — roles for Lambda, ECS, Glue, MWAA, Step Functions, etc.

- **Evaluation order (explicit):** 1. Explicit Deny (anywhere in policy chain) → always wins. 2. SCP / RCP (org-level guardrails). 3. Permission boundary (intersection — effective perms = boundary ∩ identity policy). 4. Identity policy (inline + managed).
- An explicit `Deny` overrides any `Allow`, even from an admin policy. There is no way to override a Deny with another Allow.
- **Cross-account access:** the external account's IAM role must be allowed to `sts:AssumeRole`, AND the target role's trust policy must list the external account as a trusted principal. Both sides must Allow.
- **Resource-based policies** (S3 bucket policy, SQS queue policy, KMS key policy, Secrets Manager resource policy) can grant access without the caller needing an explicit identity policy Allow — useful for cross-account.
- **Service roles** (Lambda execution role, ECS task role, Glue job role) are assumed by the AWS service, not a human. Never attach AdministratorAccess to a service role.
- `sts:AssumeRoleWithWebIdentity` is how Cognito Identity Pools vend IAM credentials to authenticated users.
- Conditions: `aws:SourceIp`, `aws:RequestedRegion`, `s3:prefix`, `kms:ViaService` — use them to tighten policies beyond resource ARNs alone.

---

## CloudWatch

**What it is / how he used it:** Monitoring, logs, and metrics for every AWS service; used for Lambda duration/error alarms, Redshift query metrics, and MWAA task logs.

- **Metric resolution tiers and retention:** 1-minute → 15 days; 5-minute → 63 days; 1-hour → 455 days (~15 months). Metrics are **auto-aggregated** to coarser resolutions and expire after 15 months total.
- Data points must be **within 2 weeks** of the current time to be accepted by PutMetricData. Older data is rejected silently.
- **Namespace** is required for every custom metric — it must not start with `AWS/` (that prefix is reserved). Example: `YunoApp/Processing`.
- **Metric Math** lets you combine metrics into derived signals (e.g., error rate = `errors / invocations * 100`) without Lambda or Glue code.
- **Log Insights** query syntax: `fields`, `filter`, `stats`, `sort`, `limit`. Billed per GB scanned. Write targeted queries against specific log groups.
- Composite Alarms combine multiple alarms with AND/OR logic — reduces alarm noise from correlated failures.
- **Embedded Metric Format (EMF):** write structured JSON logs with `_aws.Metrics` schema from Lambda/ECS and CloudWatch auto-parses them as metrics. No explicit PutMetricData call needed.

---

## VPC

**What it is / how he used it:** Network isolation for RDS, ECS, EMR, and Lambda; VPC endpoints used to keep S3/DynamoDB traffic private.

- **NAT Gateway:** lives in a **public subnet**; private-subnet resources route outbound internet traffic through it. Billed per GB + per-hour. One per AZ for HA.
- **Gateway Endpoint (S3 / DynamoDB only):** added as a route-table entry, no ENI, no SG, **free**. Traffic stays within AWS network. Preferred over NAT GW for S3/DynamoDB access from private subnets.
- **Interface Endpoint (PrivateLink):** creates an ENI in your subnet with a private IP. Security groups apply. Works for most AWS services (ECR, Secrets Manager, STS, etc.). Billed per hour + per GB.
- **Route table CIDR matching:** most-specific prefix wins. `10.0.1.0/24` beats `10.0.0.0/16` for a packet destined to `10.0.1.5`.
- **Subnet is single-AZ** — you cannot span a subnet across AZs. Build HA by creating subnets in each AZ.
- **Security groups** are stateful (return traffic automatically allowed). **NACLs** are stateless (must allow both inbound and outbound explicitly). NACLs evaluated in rule-number order; first match wins.
- VPC Flow Logs capture IP-level metadata (src IP, dst IP, port, action ACCEPT/REJECT). They do NOT capture payload content. Useful for security audits and debugging connectivity.
- **VPC peering** is non-transitive — if A peers with B and B peers with C, A cannot reach C through B.

**In interviews:** "We use Gateway Endpoints for S3 and DynamoDB so EMR and Lambda never touch the NAT Gateway for those calls — cuts egress cost and removes NAT as a bottleneck."

---

## Rapid-fire Q&A

**Q: What is the default `ResultPath` in Step Functions?**
A: `"$"` — it replaces the entire input JSON with the task result.

**Q: How do you pass the raw input through a Step Functions state without merging the result?**
A: Set `ResultPath: null`. The result is discarded; original input passes to the next state.

**Q: In what order does Step Functions apply ResultSelector, ResultPath, OutputPath?**
A: ResultSelector first (reshapes raw result) → ResultPath (writes it into input) → OutputPath (slices what goes downstream).

**Q: Where do MWAA Connections live in Secrets Manager and what config enables it?**
A: Path `airflow/connections/{conn_id}`; config: `secrets.backend = airflow.providers.amazon.aws.secrets.secrets_manager.SecretsManagerBackend`.

**Q: What is the DynamoDB per-partition hard limit?**
A: 3,000 RCU / 1,000 WCU and 10 GB per partition key value.

**Q: What is the difference between a GSI and an LSI in DynamoDB?**
A: GSI has its own capacity and no 10 GB cap; LSI shares table capacity and has a 10 GB per-partition cap. LSI must be created at table creation; GSI can be added later.

**Q: What does an eventually-consistent DynamoDB read cost?**
A: ½ RCU per 4 KB (half the cost of a strongly-consistent read).

**Q: Why does Glue's incremental crawl miss schema changes?**
A: Incremental crawls only detect new partitions. Schema changes or deleted partitions require a full crawl.

**Q: When does a Glue job bookmark advance?**
A: Only on successful completion. A failed run leaves the bookmark unchanged so data is not skipped.

**Q: What is the Lambda hard timeout?**
A: 15 minutes. There is no way to extend it — use Step Functions or Glue for longer workloads.

**Q: What Lambda memory gives you exactly 1 vCPU?**
A: 1,769 MB.

**Q: What is the default Kinesis shard retention?**
A: 24 hours. Extendable to 365 days.

**Q: What is Kinesis enhanced fan-out and when would you use it?**
A: A registered consumer that gets a dedicated 2 MB/s per shard via HTTP/2 push (SubscribeToShard). Use when multiple consumers compete on the standard 2 MB/s shared read throughput.

**Q: What is the default SQS visibility timeout?**
A: 30 seconds.

**Q: Why must an SQS DLQ match the type of its source queue?**
A: FIFO queues require FIFO DLQs; standard queues require standard DLQs. Mismatched type causes queue creation/configuration to fail.

**Q: What type of SQS queue must be used as an EventBridge rule target DLQ?**
A: Standard SQS only — FIFO is not supported as an EventBridge DLQ target.

**Q: Where does an SNS filter policy look by default?**
A: `MessageAttributes`. You must set `FilterPolicyScope` to `MessageBody` to filter on the JSON message body.

**Q: What is the IAM evaluation result when an explicit Deny and an Allow both apply?**
A: The Deny wins — always. There is no way to override a Deny with another Allow.

**Q: How does cross-account IAM access work?**
A: Both sides must Allow: the caller's identity policy must allow `sts:AssumeRole`, AND the target role's trust policy must list the caller's account/principal.

**Q: What are the three VPC endpoint types and their cost model?**
A: Gateway Endpoint (S3/DynamoDB, route table, free); Interface Endpoint (ENI + SG, billed per hour + GB); Transit Gateway (not an endpoint but used for multi-VPC routing).

**Q: What is the Redshift Spectrum cost model?**
A: $5 per TB scanned. Parquet + partition pruning reduces scanned bytes and therefore cost.

**Q: What happens if Redshift VACUUM is not run?**
A: Deleted rows are soft-deleted and waste disk space; re-sorted blocks degrade sort-key filtering. Query performance degrades over time.

**Q: Which Aurora Postgres read replica is promoted during failover?**
A: The one with the lowest failover tier number. Within the same tier, Aurora picks the replica with the least lag.

**Q: What Cognito Lambda trigger adds custom claims to tokens?**
A: Pre-Token Generation trigger — the only trigger that can inject or suppress claims before token issuance.

**Q: What prefix do Cognito custom attributes have in the token?**
A: `custom:` — e.g., `custom:tenant_id`. Always strings, regardless of what you intend them to represent.

**Q: What is the API Gateway max timeout for synchronous Lambda integrations?**
A: 29 seconds — a hard limit for REST APIs.

**Q: What CloudWatch retention applies to 1-minute resolution metrics?**
A: 15 days. After that they are aggregated to 5-minute (63 days) then 1-hour (455 days).

**Q: What is the minimum age for an object to transition from S3 Standard to Standard-IA via lifecycle?**
A: 30 days.

**Q: Why might S3 lifecycle fail to transition small objects?**
A: Objects smaller than 128 KB are not transitioned — they stay in their current storage class regardless of the lifecycle rule.
