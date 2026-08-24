# Apache Iceberg on AWS — Athena + Glue Catalog + S3

The production-realistic Iceberg lab: **Glue Data Catalog** (a real catalog with atomic commits, unlike the local filesystem catalog), **S3** for storage, and **Athena** as a serverless SQL engine. No cluster, no Spark, no jars — and nothing bills while idle.

Companion to [docs/11_lakehouse_table_formats.md](../../docs/11_lakehouse_table_formats.md). Delta runs locally (`hands_on/lakehouse/`); Iceberg lives here because its real-world stack *is* a managed catalog.

---

## 💸 Cost — this is genuinely cheap

| Resource | Pricing | This lab |
|---|---|---|
| Athena | $5 per **TB scanned** (10 MB min/query) | Toy tables → **fractions of a cent** total |
| S3 | ~$0.023/GB-month + tiny request cost | A few KB of data → **~$0** |
| Glue Data Catalog | First 1M objects + 1M requests/month **free** | **$0** |

Realistic total for a full run: **well under $0.01.** The only real risk is *forgetting to delete the S3 bucket* — so:

> **Before you start:** set an AWS **Budget alarm** (Billing → Budgets → e.g. $5/month) and run `teardown.sh` when done.

---

## Prerequisites

- An AWS account + the **AWS CLI** configured (`aws configure` or SSO). Use a **sandbox account**, never long-lived root keys.
- Athena **engine version 3** (default for new workgroups — required for Iceberg).
- A region with Athena + Glue (e.g. `us-east-1`).

```bash
export AWS_REGION=us-east-1
export ICEBERG_BUCKET=iceberg-lab-<your-unique-suffix>   # S3 names are global
```

---

## Run order

```bash
cd hands_on/aws_iceberg

# 1. Create the S3 bucket, Glue database, and point Athena's output at the bucket
./setup.sh

# 2. Run the SQL. Easiest: open the Athena console, set the workgroup, paste from iceberg.sql.
#    Or substitute the bucket and run statement-by-statement via the CLI helper notes in iceberg.sql.
#    First replace the placeholder:
sed "s|__BUCKET__|$ICEBERG_BUCKET|g" iceberg.sql > iceberg.generated.sql
#    Then paste iceberg.generated.sql into Athena (Query editor → workgroup 'primary').

# 3. Delete everything
./teardown.sh
```

---

## What the SQL demonstrates (and why it matters)

1. **Hidden partitioning** — `PARTITIONED BY (day(event_ts))`. The table has no `dt` column; you query the **raw** `event_ts` and Iceberg prunes automatically. (doc 11 §4)
2. **Metadata tables** — `events$partitions`, `events$snapshots`, `events$history`, `events$files` expose the Iceberg metadata as queryable tables.
3. **MERGE / UPDATE / DELETE** — row-level DML on a data-lake table (Athena engine v3).
4. **Time travel** — `FOR TIMESTAMP AS OF` and `FOR VERSION AS OF <snapshot_id>`.
5. **Schema evolution** — `ADD COLUMNS` / `CHANGE COLUMN` (rename), safe because Iceberg tracks columns by field-ID.
6. **OPTIMIZE / VACUUM** — `OPTIMIZE ... REWRITE DATA USING BIN_PACK` (compaction) and `VACUUM` (snapshot/orphan cleanup).
7. **Partition evolution** — included with a caveat: depending on Athena version this may need a Glue/Spark job instead. The Spark fallback syntax is in the SQL file. This is the one Iceberg feature whose Athena support has lagged — worth knowing in an interview.

---

## Real experience you can't get locally

- A **real catalog** (Glue) doing atomic commit/compare-and-swap on S3 — the thing the local filesystem catalog fakes and the reason it's unsafe in production (doc 11 §2, Q9).
- Querying the **same Iceberg table from multiple engines** — once it's in Glue, EMR/Spark, Redshift Spectrum, and Snowflake can all read it. That multi-engine openness is Iceberg's whole point.

---

## Teardown checklist

`teardown.sh` will: drop the Athena/Iceberg table (removes data files), delete the Glue database, and empty + delete the S3 bucket. Verify in the console that the bucket is gone.
