# 08 — Query Optimization Playbook — the "this runs 40 minutes, fix it" question

**How to use this doc:** This is the **engine-agnostic method** for the "here's a slow query/job, diagnose and optimize it" question that shows up in the SQL round, the Spark round, and system-design deep-dives. It's deliberately cross-cutting — the SQL/MPP specifics live in [03 §4](03_advanced_sql.md#4-query-optimization--mpp-postgres-vs-redshift) and the Spark specifics in [07](07_spark_internals.md); this doc is the **framework that sits on top of both** so you answer with a *method*, not a grab-bag of tricks.

> **The whole answer in one sentence:** *Measure first (read the plan), find the single dominant cost, fix that one thing, re-measure — repeat. Rewrites and physical changes come after the plan tells me where the time goes, never before.*

The junior answer is "add an index." The senior answer is a **repeatable diagnostic loop**. Interviewers are testing the loop, not whether you can name optimizations.

---

## Table of Contents

1. [Step 0 — Clarify before touching anything](#step-0--clarify-before-touching-anything)
2. [Step 1 — Measure, don't guess](#step-1--measure-dont-guess)
3. [Step 2 — The bottleneck table (cross-engine)](#step-2--the-bottleneck-table-cross-engine)
4. [Step 3 — Rewrite the query](#step-3--rewrite-the-query)
5. [Step 4 — Physical / structural levers](#step-4--physical--structural-levers)
6. [Step 5 — Verify and lock it in](#step-5--verify-and-lock-it-in)
7. [The 60-second spoken answer](#the-60-second-spoken-answer)

---

## Step 0 — Clarify before touching anything

Never start optimizing a query you don't understand. Ask:

- **Which engine?** Postgres (row-store OLTP) vs. Redshift/Snowflake/BigQuery (columnar MPP) vs. Spark vs. a lakehouse (Delta/Iceberg). The levers are *completely* different — a Postgres index has no analog on Redshift. See [03 §4.3](03_advanced_sql.md#43-why-fast-on-postgres-slow-on-redshift-or-vice-versa--oltp-vs-mpp).
- **Slow always, or newly slow?** This is the highest-signal question.
  - **Newly slow** → something *changed*: data volume grew past a threshold, **statistics went stale**, a join key started skewing, a good cached plan got evicted, or a partition filter silently stopped pruning. Find the change.
  - **Always slow** → the query/schema is structurally wrong. Bigger surgery.
- **How often does it run, and what's the SLA?** A dashboard hit 1000×/day justifies a materialized view; a monthly ad-hoc query does not. **Match optimization effort to run frequency** — this is a senior judgment signal.
- **What's the actual pain** — wall-clock, cost ($ per query on Snowflake/BigQuery), or blocking other jobs? "Slow" and "expensive" have different fixes.

---

## Step 1 — Measure, don't guess

> "I never optimize on intuition — I read the plan first. Guessing wastes time and usually fixes the wrong thing."

| Engine | Tool | Read it… |
|---|---|---|
| Postgres | `EXPLAIN ANALYZE` | bottom-up, inside-out (leaves run first) |
| Redshift | `EXPLAIN`, `SVL_QUERY_REPORT`, `STL_ALERT_EVENT_LOG` | check for `DS_DIST_*` (data redistribution) and disk-based steps |
| Snowflake | Query Profile UI | look for the fattest operator + "bytes spilled to local/remote" |
| Spark | `df.explain(True)`, Spark UI (Stages/SQL tab) | find the stage with the biggest shuffle read / longest tasks |
| Databricks | Query Profile / Spark UI | Photon coverage, spill, skew |

**The universal rule:**
1. Find **where the time and rows actually go** — the widest scan, the most expensive join, the step where **estimated rows ≫ actual rows** (bad stats), or a **spill to disk**.
2. **Fix the single biggest cost first, then re-measure.** Bottlenecks move — the #2 cost is often trivial once #1 is gone, or reveals itself only after.
3. Do **not** batch five changes at once — you won't know which one helped, or which one made it worse.

---

## Step 2 — The bottleneck table (cross-engine)

The same handful of root causes explain the overwhelming majority of slow queries. Recognize the symptom in the plan, apply the matching fix:

| Symptom in the plan | Root cause | Fix (SQL/MPP) | Fix (Spark/lakehouse) |
|---|---|---|---|
| Full/seq scan of a huge table | No pruning | Sargable `WHERE` on indexed/sort-key column; partition filter | Partition pruning; Parquet/Delta so only needed columns/row-groups read |
| **Est. rows ≠ actual rows** | **Stale statistics** ← *most common, most overlooked* | `ANALYZE` / recompute stats | `ANALYZE TABLE … COMPUTE STATISTICS`; let AQE re-plan |
| Huge intermediate rowset | Filtering/aggregating **after** the join | Push predicates down; filter & pre-aggregate *before* joining | Predicate & projection pushdown; filter before shuffle |
| One task/slice runs 10× longer | **Data skew** on a key | Higher-cardinality/even dist key; check `SVV_TABLE_INFO` skew ratio | Salt the skewed key; AQE skew join; broadcast the small side ([07](07_spark_internals.md)) |
| Sort/hash **spilling to disk** | Not enough memory, or too much data | Raise `work_mem`; cut rows earlier | More executor memory; reduce data before the wide op; AQE coalesce partitions |
| Nested-loop join on two big tables | Wrong join strategy | Want hash/merge join; ensure join keys indexed & **same type** | Broadcast join if one side is small; else sort-merge |
| `SELECT *` | Reading columns you never use | Project only needed columns (huge on columnar) | Column pruning — Parquet reads only referenced columns |
| Many tiny files / over-partitioning | Small-file problem, planning overhead | — | Compaction / `OPTIMIZE`; right partition granularity |
| Network redistribution (`DS_DIST_BOTH`) | Join keys not co-located | Set **dist key = join key** on both tables; ALL-distribute small dims | Co-partition / bucket on join key |

> **Type-mismatch trap** (asked surprisingly often): an `int ↔ bigint` or `text ↔ varchar` mismatch on a join key forces an implicit cast and **blocks index/zone-map use**. Always check join keys are the same type.

---

## Step 3 — Rewrite the query

Once the plan points at a logical problem, the SQL itself is often the fix:

- **Filter and aggregate early** — shrink the rowset before joins and windows, not after.
- **Kill correlated subqueries** — rewrite as joins or window functions (the per-row re-execution is the killer).
- **Drop needless `DISTINCT` / `ORDER BY`** — each forces a sort you may not need.
- **Sargable predicates** — leave the column bare: `WHERE created_at >= '2024-01-01'`, not `WHERE date(created_at) = …` or a leading-wildcard `LIKE '%foo'`. Wrapping the column in a function kills the index/zone-map.
- **Materialize a CTE** that's scanned repeatedly (some engines re-execute CTEs on every reference) into a temp table.
- **Check join order and type** — nested-loop on two big tables is a red flag; want hash or merge.
- **Window instead of self-join** for running totals, gaps-and-islands, dedup-by-latest ([03](03_advanced_sql.md)).

---

## Step 4 — Physical / structural levers

Bigger hammers, when the query is already clean but the data layout fights it:

- **Right keys / layout** — Redshift dist key = join key, sort key = filter/date column ([03 §4.4](03_advanced_sql.md#44-redshift-specific-knobs-distribution--sort-keys-skew)); Spark/lakehouse partition on the filter column, Z-order/liquid-cluster on the common predicate ([11](11_lakehouse_table_formats.md)).
- **Pre-aggregate** into a materialized view / summary table when the same heavy aggregation runs repeatedly — trade storage + refresh cost for read latency.
- **Incremental instead of full recompute** — process only the new/changed partition. Often a 100× win that no query tuning can match.
- **File hygiene** — compaction to kill the small-file problem, columnar formats, right partition granularity (not too fine, not too coarse).
- **Denormalize / OBT** for read-heavy serving — trade write complexity + storage for join elimination ([02 §5](02_data_modeling.md#5-normalize-vs-denormalize--when--the-cost)).
- **Caching / result reuse** — for repeated identical reads (Snowflake result cache, Spark `cache()` when reused across actions — not for a single pass).

---

## Step 5 — Verify and lock it in

The step juniors skip and seniors always mention:

1. **Re-run and confirm** the plan actually changed and wall-clock/cost dropped — don't assume the fix worked.
2. **Record *why* it was slow** so it doesn't silently regress: schedule the `ANALYZE`, add a partition-filter assertion to the ETL, alert on skew ratio, add a plan-regression check.
3. **Right-size the fix** — if a `SELECT *` → column-projection change got it under SLA, don't also rebuild the dist keys. Stop at "good enough for the SLA."

---

## The 60-second spoken answer

> "First I'd clarify the engine and whether it's *newly* slow — newly slow almost always means stale stats, data growth past a threshold, or a join key that started skewing. Then I read the plan — `EXPLAIN ANALYZE` or the Spark UI — and find the single dominant cost. Usually it's one of: a non-pruned full scan, a bad plan from stale statistics, a skewed or late join, or a spill to disk. I fix that one thing — refresh stats, push the predicate down, fix the dist/partition key, salt a skewed join — then re-measure, because the bottleneck moves. Query rewrites and physical changes come *after* the plan tells me where the time goes, not before. And I verify the plan actually changed and note why it was slow so it doesn't regress."

**Cross-refs:** SQL/MPP specifics → [03 §4](03_advanced_sql.md#4-query-optimization--mpp-postgres-vs-redshift) · Spark shuffle/skew/broadcast/AQE → [07](07_spark_internals.md) · Spark OOM triage & memory model → [07 Topic 17](07_spark_internals.md) · partitioning & file layout → [11](11_lakehouse_table_formats.md) · denormalization tradeoff → [02 §5](02_data_modeling.md#5-normalize-vs-denormalize--when--the-cost).
