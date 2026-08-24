# Delta Lake on AWS — Glue (PySpark) + S3 + Athena

The AWS-native Delta lab, added so **all three formats run on AWS** (Iceberg and Hudi already do). Delta *also* runs locally in [`hands_on/lakehouse/`](../lakehouse/) — do the local notebook for fast reps, do this one to see the **AWS truths a local, path-based Delta lab hides**.

A **Glue 4.0 ETL job** (managed PySpark with `--datalake-formats delta`) writes/MERGEs a Delta table to **S3**; you then register it in the **Glue Data Catalog** and read it from **Athena**. Athena can *read* Delta but **cannot write** it — so, exactly like the Hudi lab, writes come from the Glue job.

Companion to [docs/11_lakehouse_table_formats.md](../../docs/11_lakehouse_table_formats.md) §3, §6.

---

## 💸 Cost

| Resource | Pricing | This lab |
|---|---|---|
| Glue ETL | $0.44 / DPU-hour, billed per second (1-min min) | 2 × G.1X × ~2 min ≈ **$0.02–0.05 per run** |
| S3 / Glue Catalog / Athena | storage + scan pennies / catalog free | **~$0** |

Full run: **well under $0.10.** Re-run freely — still under a dollar. **All three format labs together stay under ~$1**, comfortably inside your $10 budget. The only real leak is leaving the bucket/role/job around, so run `teardown.sh`.

> Set an AWS **Budget alarm** (~$5) before starting.

---

## Prerequisites

- AWS CLI configured (sandbox account, not root keys). Permission to create IAM roles + Glue jobs.
- Athena **engine version 3** (default for new workgroups — required to read Delta natively).
- `export AWS_REGION=us-east-1` and `export DELTA_BUCKET=delta-lab-<unique>`.

---

## Run order

```bash
cd hands_on/aws_delta

./setup.sh                 # bucket, Glue DB, IAM role, upload script, create job

# run the Glue job (writes Delta, MERGE upsert, DELETE/UPDATE, time travel, OPTIMIZE, manifest)
aws glue start-job-run --region "$AWS_REGION" --job-name delta-lab-job \
  --arguments '{"--BUCKET":"'"$DELTA_BUCKET"'"}'

# watch it (wait for SUCCEEDED, ~2-3 min); check stdout in the Glue run's CloudWatch logs
# for the DESCRIBE HISTORY + versionAsOf=0 output
aws glue get-job-runs --region "$AWS_REGION" --job-name delta-lab-job \
  --query 'JobRuns[0].JobRunState'

# then register + read in Athena: replace __BUCKET__ and run query.sql
sed "s|__BUCKET__|$DELTA_BUCKET|g" query.sql > query.generated.sql
#   paste query.generated.sql into Athena (Query editor → workgroup 'primary')

./teardown.sh              # delete everything
```

---

## What it teaches (and the AWS-native gotchas you can't see locally)

1. **The log is the table** — `_delta_log/` JSON commits + Parquet, identical to the local notebook.
2. **MERGE / UPDATE / DELETE + time travel** — same Delta mechanics (doc 11 §3), driven from Spark.
3. **Path-based vs catalog-based** — Delta is a valid table on S3 with **no catalog at all**; we register it in Glue *afterwards* only so Athena can find it. Contrast Iceberg, which *needs* a catalog for atomic commits. This is the conceptual split behind the whole doc-09 decision matrix, made physical.
4. **Athena reads Delta, cannot write it** — `INSERT`/`MERGE`/`UPDATE` in Athena fail on a Delta table (query.sql shows the failing statements commented). Only the Iceberg lab does full DML in pure Athena SQL. That **read-only-for-Delta/Hudi vs full-DML-for-Iceberg asymmetry** is a classic senior-screen gotcha.
5. **Native read vs symlink manifest** — Athena engine v3 reads Delta natively (`TBLPROPERTIES('table_type'='DELTA')`, no columns, no SerDe). The job *also* runs `GENERATE symlink_format_manifest` — the older path still required by **Redshift Spectrum** and pre-v3 readers. Knowing both is the interview answer.
6. **Glue Data Catalog is the one metastore under all three formats** — the thing a local Delta lab never shows you. (The MWAA-hides-Postgres lesson: managed AWS services quietly stand on a shared backing service — here, Glue Catalog.)

---

## The three-format AWS picture (why each lab is shaped differently)

| Format | Who writes on AWS | Athena role | Catalog need |
|---|---|---|---|
| **Iceberg** | Athena itself (pure SQL) | **read + full DML** | needs a catalog (Glue) for atomic commits |
| **Hudi** | Glue/Spark job | **read only** (`_ro`/`_rt`) | syncs to Glue for read |
| **Delta** | Glue/Spark job | **read only** (native, engine v3) | path-based; Glue registration optional, for Athena |

That table *is* the doc-09 §10 decision matrix expressed as "what AWS actually lets you do." Being able to draw it cold is the goal of doing all three.

---

## ⚠️ Caveats (read before debugging)

- **Provided unverified** — these scripts weren't executed in this environment (no AWS creds here). Delta options vary across Glue/Delta versions.
- **Version sensitivity.** Targets **Glue 4.0** (bundled Delta ~2.x). If a Delta config or `GENERATE symlink_format_manifest` is rejected, check the Delta version for your Glue version.
- **`--datalake-formats delta`** loads the Delta jars and wires the SQL extensions — don't also add `--packages`, that causes conflicts.
- **Deletion vectors** (newer Delta) can break older Athena reads — this lab doesn't enable them; know that they're a Delta-vs-Athena compatibility trap.

---

## Teardown checklist

`teardown.sh` deletes: the Glue job, the IAM role (+ inline policy), the Glue database (and its tables), and empties + deletes the S3 bucket. Verify in the console that the bucket is gone.
