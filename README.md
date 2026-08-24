# Interview Checklist — Senior / Lead Data Engineer

> **How to use this repo:** Start with **[docs/00_quick_reference.md](docs/00_quick_reference.md)** — the 10-minute warm-up across every topic, with links into the deep docs. For the **shape of the actual interview**, read **[docs/22_interview_loop_l6.md](docs/22_interview_loop_l6.md)** — the L6 loop map (rounds, question banks, what each probes, and which doc preps it). Then pick a study session, follow the recommended order below, and do the hands-on exercises when the doc tells you to. Each doc is self-contained — you can also jump straight to the topic you are weakest on. Skim 00 again right before any interview.

---

## Table of Contents

1. [Doc Index](#doc-index)
2. [Recommended Study Order](#recommended-study-order)
3. [Hands-on Quick Start](#hands-on-quick-start)
4. [Exporting to .docx / PDF](#exporting-to-docx--pdf)

---

## Doc Index

| # | File | What it covers | Type |
|---|------|----------------|------|
| 00 | [docs/00_quick_reference.md](docs/00_quick_reference.md) | **Start here.** 10-minute warm-up across all topics — key numbers, decision rules, and interview triggers, each linking to its deep doc | Reference |
| 01 | [docs/01_data_engineering.md](docs/01_data_engineering.md) | Core DE vocabulary: SCD, CDC, idempotency, data contracts, partitioning, star/snowflake schema, backfilling | Reference |
| 02 | [docs/02_data_modeling.md](docs/02_data_modeling.md) | **Data modeling deep-dive** for the modeling round: OLTP vs OLAP, facts/dimensions & grain, full SCD 0–6, bridge tables & temporal many-to-many, normalize vs denormalize cost, fact partitioning vs query patterns, and worked use-cases (e-commerce pricing, clickstream, ride-share, temporal segments) | Reference |
| 03 | [docs/03_advanced_sql.md](docs/03_advanced_sql.md) | 15 senior SQL patterns with Postgres-runnable examples: window functions, gaps-and-islands, anti-joins, cohort analysis, recursive CTEs, plus query optimization & MPP (EXPLAIN, Redshift dist/sort keys) | Reference + Hands-on |
| 04 | [docs/04_python_for_data_engineers.md](docs/04_python_for_data_engineers.md) | Python depth for DE: data structures, generators, decorators, context managers, typing; API calls (requests, auth, pagination, retries, streaming, async httpx); API types (REST/GraphQL/gRPC/webhooks); GIL, threads vs processes vs asyncio, ThreadPoolExecutor, ProcessPoolExecutor; DE coding problems (flatten JSON, top-K, manual join) | Reference + Hands-on |
| 05 | [docs/05_python_dsa_questions.md](docs/05_python_dsa_questions.md) | **Python DSA question bank** for the coding round — questions only, calibrated to L5/L6 DE difficulty (~15 Easy, 16 Medium, 7 Medium-Hard), DE-flavored, with a pattern index | Practice |
| 06 | [docs/06_python_de_interview_drills.md](docs/06_python_de_interview_drills.md) | **Python DE interview drills (skim sheet)** — 22 DE-flavored drills: Counter/group-by/agg, dedup/keep-latest, sliding-window/sessionize, parsing/generators/chunking, multi-source BFS backstop, Pythonic-idiom cheat + gotchas. Every snippet smoke-tested; the cram-before-interview cut of 04/05 | Practice |
| 07 | [docs/07_spark_internals.md](docs/07_spark_internals.md) | Spark internals tied to runnable scripts: Catalyst, DAG/stages/tasks, shuffle, AQE, skew, broadcast join, memory model, Parquet pushdown, Structured Streaming + Kafka (exactly-once, foreachBatch) | Reference + Hands-on |
| 08 | [docs/08_query_optimization_playbook.md](docs/08_query_optimization_playbook.md) | **Engine-agnostic "this query runs 40 minutes, fix it" playbook**: the measure→find-dominant-cost→fix-one→re-measure loop, a cross-engine bottleneck table (SQL/MPP + Spark/lakehouse), query rewrites, physical levers, and the 60-second spoken answer. Sits on top of 03 §4 and 07 | Reference |
| 09 | [docs/09_airflow_internals.md](docs/09_airflow_internals.md) | Airflow architecture, executor types, task lifecycle, XComs, deferrable operators, MWAA specifics | Reference + Hands-on |
| 10 | [docs/10_dbt_deep_dive.md](docs/10_dbt_deep_dive.md) | dbt end-to-end: materializations, incremental strategies, snapshots (SCD2), tests, macros, exposures, 200+ model apollo context | Reference |
| 11 | [docs/11_lakehouse_table_formats.md](docs/11_lakehouse_table_formats.md) | Open table formats deep-dive: Delta vs Iceberg vs Hudi, transaction logs, COW vs MOR, schema/partition evolution, partitioning/bucketing/Z-Order/liquid clustering, compaction, decision matrix | Reference + Hands-on |
| 12 | [docs/12_streaming_and_realtime.md](docs/12_streaming_and_realtime.md) | **Streaming & real-time (biggest gap — scaffold)**: batch-vs-stream judgment, event-time vs processing-time, watermarks/windows/triggers, at-most/at-least/exactly-once, checkpointing & state, stream–table duality & joins, Kafka vs Kinesis vs MSK vs Firehose, Spark Structured Streaming vs Flink, CDC→lakehouse, Lambda vs Kappa. `[fill]` markers = own experience | Reference + Hands-on |
| 13 | [docs/13_json_schema_inference_ingestion.md](docs/13_json_schema_inference_ingestion.md) | **JSON schema inference & evolving-schema ingestion (raw→bronze)**: reading API-output JSON with a known schema (`from_json`/explicit `StructType`) vs inference; the corrupt-record/dead-letter path; recursive schema-merge with type widening; writing typed Parquet; evolving the Glue Catalog table (`update_table` / `enableUpdateCatalog`) — why additive evolution is safe on Athena | Reference + Hands-on |
| 14 | [docs/14_aws_refresher.md](docs/14_aws_refresher.md) | AWS service deep-dives with the exact gotchas that prove hands-on use: S3, DynamoDB, Redshift, Aurora, Glue, Step Functions, MWAA, Kinesis, SQS/SNS, IAM, VPC | Reference |
| 15 | [docs/15_databricks_platform.md](docs/15_databricks_platform.md) | Databricks platform for mandatory-Databricks JDs: Unity Catalog, workflows, DLT, Photon, cluster types, Free-Edition lab | Reference + Hands-on |
| 16 | [docs/16_swe_system_design.md](docs/16_swe_system_design.md) | SWE system design fundamentals: CAP theorem, ACID, sharding, caching, back-of-envelope estimation, observability, rate limiting | Reference |
| 17 | [docs/17_de_system_design_framework.md](docs/17_de_system_design_framework.md) | DE-specific system design: the 6-step framework, requirements gathering, back-of-envelope for data volume, batch vs streaming, Lambda vs Kappa, medallion modeling, file formats, data quality, backfills | Reference |
| 18 | [docs/18_data_architecture_platform.md](docs/18_data_architecture_platform.md) | **Data architecture & platform** (the senior/lead layer): reference platform architecture, governance/catalog/lineage, data contracts & schema management, data quality as a system, observability/SLAs, multi-tenancy & cost, centralized vs lakehouse vs data mesh | Reference |
| 19 | [docs/19_product_analytical_sense.md](docs/19_product_analytical_sense.md) | **Product & analytical sense for DEs** (Meta/Netflix gap): defining metrics, the metric-drop RCA framework, designing data behind a product, experimentation/A-B testing, QoE/streaming metrics | Reference |
| 20 | [docs/20_behavioral_star.md](docs/20_behavioral_star.md) | STAR story bank for 8 competencies mapped to your real projects, **plus the Amazon Leadership Principles overlay** (LP→story map, drafted stories for Dive Deep / Highest Standards / Invent & Simplify / Earn Trust / Think Big / Frugality / Disagree & Commit / Hire & Develop, and Bar Raiser prep) | Reference |
| 21 | [docs/21_resume_talking_points.md](docs/21_resume_talking_points.md) | "Walk me through &lt;project&gt;" prep for yuno, dejavu, daxter, docket, purchase-register, apollo, rave — architecture, scale, tradeoffs, follow-ups | Reference |
| 22 | [docs/22_interview_loop_l6.md](docs/22_interview_loop_l6.md) | **The L6 loop map.** All 7 rounds, the real per-round question bank, what each question is *probing*, the "LPs in every round" warning, Bar Raiser veto, and a round→prep-doc coverage map | Reference |
| 23 | [docs/23_negotiation_and_hr.md](docs/23_negotiation_and_hr.md) | **HR screen, comp negotiation & reverse questions**: golden rules of comp talk, handling the current-CTC anchor, full recruiter-call script (expectations, band pushback, using a competing offer, offer-stage counter), and the scored "do you have questions for me?" close — India-market calibrated | Reference |
| 24 | [docs/24_security_incident_rave.md](docs/24_security_incident_rave.md) | **The security-incident story** (rave test environment, Goldman Sachs) — told at three lengths, with an observed-vs-inferred table so you never overclaim, the symptom-vs-persistence core, two competing hypotheses and the CloudTrail signal that separates them, follow-ups incl. the forensic-evidence lesson, and a "what not to say" list | Reference |

---

## Recommended Study Order

Work through this order if you have 5–7 days. It builds from foundations to specialisms, then wraps with the interview layer.

> **Read [22 — L6 Loop Map](docs/22_interview_loop_l6.md) first** (≈15 min) so you know what each round tests before you study for it.

| Day | Doc(s) | Why this order |
|-----|--------|----------------|
| Day 1 | 01 Data Engineering + 02 Data Modeling | Foundation vocabulary, then the modeling round deep-dive (facts/grain/SCD/bridge tables/use-cases) it feeds into |
| Day 2 | 03 Advanced SQL + hands_on/sql | Load the schema and write answers before reading solutions |
| Day 3 | 04 Python for Data Engineers + hands_on/python + 05 DSA questions | Run the notebooks (API calls, ThreadPool vs ProcessPool, asyncio fan-out). Seeing the GIL timings live is the point. Then drill the coding-round questions in 05 cold; 06 is the skim-sheet cut of both for the day before an interview |
| Day 4 | 07 Spark Internals + hands_on/spark + 08 Query Optimization | Run every notebook, read the Spark UI; concept sticks fastest when you see the evidence. 08 sits directly on top of 03 §4 + 07 — read it while the Spark UI evidence is fresh |
| Day 5 | 09 Airflow Internals + 10 dbt Deep Dive | Pair these — your airflow orchestrates your dbt models in production |
| Day 6 | 11 Lakehouse Table Formats + hands_on/lakehouse (+ aws_iceberg / aws_hudi) + 12 Streaming + 13 JSON Ingestion | Run the Delta lab, then learn where Iceberg/Hudi win. High-ROI senior/lead topic. 12 (streaming semantics — the biggest gap) and 13 (raw→bronze ingestion) build straight on the lakehouse sink |
| Day 7 | 14 AWS Refresher + 15 Databricks (if the JD needs it) | Re-anchor service knowledge; tie it back to the Spark/Airflow/lakehouse labs you just ran. 15 is the AWS→Databricks translation for mandatory-Databricks JDs |
| Day 8 | 16 SWE System Design + 17 DE System Design + 18 Data Architecture & Platform | 16 = SWE fundamentals (CAP, sharding, caching); 17 = the DE-specific 6-step framework; 18 = the platform/architecture layer (governance, contracts, DQ-as-system, observability, cost, data mesh). Back-of-envelope in 16/17 — QPS vs events/bytes-per-day |
| Day 9 | 20 Behavioral STAR (+ LP overlay §5, cross-company map §6) + 21 Resume + 19 Product & Analytical Sense | Rehearse stories out loud (2 min). Map to LPs (§5) and re-key for Netflix/Meta/Uber (§6); **fill in the `DRAFTED BY CLAUDE` stories**. Then drill **19** — defining metrics + the metric-drop RCA framework (the Meta/Netflix analytical-sense round) |

> **Short on time?** Do 01 (DE), 02 (Data Modeling), 07 (Spark), 17 (DE System Design), and 20 (Behavioral + LP overlay) minimum — and skim 22 to know the loop shape. Those cover the widest surface area for senior DE loops, and 17/02 are the rounds most candidates under-prepare for.

---

## Hands-on Quick Start

### Spark (Jupyter + Spark UI)

```bash
cd hands_on/spark
docker compose up
```

- Jupyter: [http://localhost:8888](http://localhost:8888)
- Spark UI: [http://localhost:4040](http://localhost:4040)

Open any `0N_*.ipynb` notebook in Jupyter. Run the cell, then switch to the Spark UI to see stages, tasks, and shuffle read/write bytes. That is the exercise. The `README.md` inside `hands_on/spark/` has per-notebook instructions.

### Lakehouse (Delta Lake)

```bash
cd hands_on/lakehouse
docker compose up
```

- Jupyter Lab: [http://localhost:8888](http://localhost:8888) — token is `lakehouse`
- Spark UI: [http://localhost:4040](http://localhost:4040)

Open `01_delta_lake.ipynb` and run top to bottom. The first cell downloads the Delta jars (needs internet, cached after). Demonstrates the transaction log, MERGE upsert, time travel, OPTIMIZE/ZORDER, and VACUUM. Pair with [docs/11_lakehouse_table_formats.md](docs/11_lakehouse_table_formats.md). Uses the same image/ports as the Spark lab — run one at a time.

### Iceberg & Hudi on AWS (cheap, serverless)

The lakehouse table formats whose real-world stack is a managed catalog. Both are cost-guarded (well under a dollar; tear down after) — set an AWS Budget alarm first.

```bash
# Iceberg — Athena + Glue Catalog + S3 (serverless SQL)
cd hands_on/aws_iceberg && export AWS_REGION=us-east-1 ICEBERG_BUCKET=iceberg-lab-<unique>
./setup.sh        # then run iceberg.sql in Athena;  ./teardown.sh when done

# Hudi — Glue (PySpark) job + S3 + Glue Catalog, read in Athena
cd hands_on/aws_hudi && export AWS_REGION=us-east-1 HUDI_BUCKET=hudi-lab-<unique>
./setup.sh        # start the Glue job, then run query.sql in Athena;  ./teardown.sh when done
```

Pair with [docs/11_lakehouse_table_formats.md](docs/11_lakehouse_table_formats.md). Delta runs locally (above); Iceberg/Hudi are AWS because they need a real catalog.

### Airflow

```bash
cd hands_on/airflow
docker compose up
```

- Airflow UI: [http://localhost:8080](http://localhost:8080) (default creds: `admin` / `admin`)

DAGs live in `hands_on/airflow/dags/`. Edit a DAG, watch the scheduler pick it up within 30 seconds (default `min_file_process_interval`). The `README.md` inside `hands_on/airflow/` has specific exercises tied to doc 09.

### Python (API calls + concurrency)

```bash
cd hands_on/python
pip install requests httpx nest_asyncio   # httpx optional; nest_asyncio lets asyncio.run() work in Jupyter
```

Open the notebooks in Jupyter Lab / VS Code and run top to bottom — `01_api_calls_retries.ipynb` (requests + retry + pagination), `02_threadpool_vs_processpool.ipynb` (GIL: I/O threads win, CPU processes win), `03_asyncio_fanout.ipynb` (async fan-out), plus `gil_demos/` and `api_drills/`. The CPU/ProcessPool demos import their workers from helper modules (`concurrency_workers.py`, `gil_demos/gil_workers.py`) so `ProcessPoolExecutor` works inside a notebook. Run on a multi-core machine for the full timing effect. See [hands_on/python/README.md](hands_on/python/README.md) for the full index; pair with [docs/04_python_for_data_engineers.md](docs/04_python_for_data_engineers.md).

### SQL (Postgres in DBeaver)

Start a local Postgres instance (Docker or native). In DBeaver (or psql):

```sql
-- One-shot: schema + seed data (+ row-count sanity check)
\i hands_on/sql/00_setup_all.sql
```

Then open [docs/03_advanced_sql.md](docs/03_advanced_sql.md), read each pattern prompt, write your own answer in DBeaver, and compare against the reference solution in the doc.

---

## Exporting to .docx / PDF

Use [pandoc](https://pandoc.org/installing.html) to convert any doc for sharing or printing.

```bash
# Word doc
pandoc docs/14_aws_refresher.md -o 14_aws_refresher.docx

# PDF (requires a LaTeX engine — e.g. tlmgr install collection-latexrecommended)
pandoc docs/14_aws_refresher.md -o 14_aws_refresher.pdf

# All docs to Word in one shot
for f in docs/*.md; do pandoc "$f" -o "$(basename "$f" .md).docx"; done
```
