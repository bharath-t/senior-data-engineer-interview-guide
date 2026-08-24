# Apache Hudi on AWS — Glue (PySpark) + S3 + Athena

Hudi's industry-standard AWS stack: a **Glue ETL job** (managed PySpark with native Hudi support) writes/upserts Hudi tables to **S3** and syncs them to the **Glue Data Catalog**; **Athena** then reads them. Athena can *read* Hudi but **cannot write** it — so unlike the Iceberg lab (pure Athena SQL), Hudi needs the Glue job for writes.

Companion to [docs/11_lakehouse_table_formats.md](../../docs/11_lakehouse_table_formats.md) §5–6.

---

## 💸 Cost

| Resource | Pricing | This lab |
|---|---|---|
| Glue ETL | $0.44 / DPU-hour, billed per second (1-min min) | 2 × G.1X workers × ~2 min ≈ **$0.02–0.05 per run** |
| S3 / Glue Catalog / Athena | storage + scan pennies / catalog free | **~$0** |

Running the job **several times** (re-upsert, COW vs MOR, retries) stays comfortably **under a dollar** — well within a $10–15 budget. The only real risk is leaving the bucket/role/job around, so run `teardown.sh`.

> Set an AWS **Budget alarm** (~$5) before starting.

---

## Prerequisites

- AWS CLI configured (sandbox account, not root keys). Permission to create IAM roles + Glue jobs.
- `export AWS_REGION=us-east-1` and `export HUDI_BUCKET=hudi-lab-<unique>`.

---

## Run order

```bash
cd hands_on/aws_hudi

./setup.sh                 # bucket, Glue DB, IAM role, upload script, create job

# run the Glue job (writes COW + MOR tables, upserts, syncs to Glue Catalog)
aws glue start-job-run --region "$AWS_REGION" --job-name hudi-lab-job \
  --arguments '{"--BUCKET":"'"$HUDI_BUCKET"'"}'

# watch it (wait for SUCCEEDED, ~2-3 min)
aws glue get-job-runs --region "$AWS_REGION" --job-name hudi-lab-job \
  --query 'JobRuns[0].JobRunState'

# then run query.sql in the Athena console
./teardown.sh              # delete everything
```

---

## What it teaches

1. **Record-level upsert** — the second batch updates `t2` and inserts `t4`; Hudi's index locates `t2`'s file without a scan. This cheap key-upsert is Hudi's whole reason to exist (doc 11 §5).
2. **Copy-on-Write** (`trips_cow`) — upserts rewrite the affected file group; reads are plain Parquet.
3. **Merge-on-Read** (`trips_mor`) — upserts append row-based **`.log`** files next to base Parquet. Hive-sync creates two Athena tables:
   - `trips_mor_ro` — **read-optimized**: base files only, faster, slightly stale until compaction.
   - `trips_mor_rt` — **real-time**: merges base + logs at read time, always current, costs the merge.
   Comparing `_ro` vs `_rt` *is* the COW/MOR trade-off (doc 11 §6) made visible.
4. **Glue Catalog sync** — the same S3 tables become queryable from Athena (and EMR, Redshift Spectrum) — real multi-engine behavior.

Inspect `s3://$HUDI_BUCKET/hudi/` to see the `.hoodie/` **timeline** and, under `trips_mor/`, the `.log` files.

---

## ⚠️ Caveats (read before debugging)

- **Version sensitivity.** This targets **Glue 4.0** (bundled Hudi ~0.12). Hudi options and the `_ro`/`_rt` sync behavior vary across Hudi versions — if a write option is rejected, check the Hudi version for your Glue version. These scripts are **provided unverified** (they weren't run in this environment).
- **`--datalake-formats hudi`** is what loads the Hudi jars — don't also add `--packages`, that causes conflicts.
- **MoR real-time reads in Athena** depend on the Athena/Hudi version; if `_rt` errors, `_ro` still demonstrates read-optimized.

---

## Teardown checklist

`teardown.sh` deletes: the Glue job, the IAM role (+ inline policy), the Glue database (and its tables), and empties + deletes the S3 bucket. Verify in the console.
