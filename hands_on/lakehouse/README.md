# Lakehouse Table Formats — Hands-On Lab

Runnable companion to [docs/11_lakehouse_table_formats.md](../../docs/11_lakehouse_table_formats.md). Uses **Delta Lake (OSS)** because it runs with a single Maven coordinate — the transaction-log / MERGE / time-travel / compaction mechanics it demonstrates are identical in concept to Iceberg and Hudi (whose syntax equivalents are in the last notebook cell and in doc 11).

## Prerequisites

- Docker Desktop running (≥ 4 GB to Docker).
- Ports 8888 and 4040 free.
- **Internet on first run** — the first cell pulls the Delta jars from Maven. They're cached in the `ivy-cache` Docker volume, so subsequent runs are fast.

## Startup

```bash
cd /Users/bharaththati/ws/claude_projects/interview_checklist/hands_on/lakehouse

docker compose up -d
docker compose ps
```

Open in browser:
- **Jupyter Lab:** http://localhost:8888 — token is `lakehouse`
- **Spark UI:** http://localhost:4040 — appears after the first SparkSession starts

> Note: this lab uses the same image and ports as `hands_on/spark`. Run one lab at a time, or change the ports here if you want both up.

## Running

Open `01_delta_lake.ipynb` in Jupyter and run cells top to bottom. The first cell (SparkSession + Delta package download) is slow once, then cached.

## Notebook index

| Notebook | Topic | What to watch |
|---|---|---|
| `01_delta_lake.ipynb` | Delta transaction log, MERGE upsert, UPDATE/DELETE + DESCRIBE HISTORY, time travel, schema evolution, OPTIMIZE + ZORDER, VACUUM | The `_delta_log/` JSON commits printed each step; time travel breaking after VACUUM |

### What `01_delta_lake.ipynb` teaches

1. **The log is the table** — writing data produces Parquet files *and* a `_delta_log/` JSON commit listing which files are live at that version.
2. **MERGE** — atomic insert-or-update by key; the CDC / SCD building block.
3. **UPDATE / DELETE / DESCRIBE HISTORY** — row-level DML plus the full audit log of commits.
4. **Time travel** — `versionAsOf` reads the file set an old commit points to.
5. **Schema evolution** — enforcement rejects a new column; `mergeSchema=true` adds it (old rows → NULL).
6. **OPTIMIZE + ZORDER** — compact small files and cluster by a column. (Liquid clustering / `CLUSTER BY` is Databricks-only and noted inline.)
7. **VACUUM** — physically delete unreferenced files; demonstrates that this **ends time travel** to vacuumed versions — the storage-vs-rollback trade-off.

## All three formats also run on AWS

This local notebook is the fast path for Delta reps. To see the **AWS-native truths a local lab hides** (Glue Catalog as the shared metastore, the read-only-vs-full-DML asymmetry across engines, path-based vs catalog-based), all three formats have AWS labs — each with setup/teardown scripts and cost guardrails (**all three together < ~$1**):

- **Iceberg** → [`hands_on/aws_iceberg/`](../aws_iceberg/) — Athena + Glue Catalog + S3 (serverless SQL, pennies). Athena does full DML here.
- **Hudi** → [`hands_on/aws_hudi/`](../aws_hudi/) — Glue (PySpark) job + S3 + Glue Catalog, read-only in Athena (~$0.02–0.05/run).
- **Delta** → [`hands_on/aws_delta/`](../aws_delta/) — Glue (PySpark) job + S3, registered in Glue, read-only in Athena (~$0.02–0.05/run). Same mechanics as this notebook, on the real stack.

See [docs/11_lakehouse_table_formats.md](../../docs/11_lakehouse_table_formats.md) for the concepts, and the three-format AWS table in [`aws_delta/README.md`](../aws_delta/README.md).

## Shutdown

```bash
docker compose down          # keep the jar cache
docker compose down -v       # also drop the ivy-cache volume
```

## Troubleshooting

| Problem | Fix |
|---|---|
| First cell hangs / jar errors | Needs internet to fetch `io.delta:delta-spark_2.12:3.2.0`; check connectivity, re-run the cell |
| `Address already in use: 4040` | The `hands_on/spark` lab is running; stop it or change ports |
| Jupyter token prompt | Token is `lakehouse` |
| `VACUUM` complains about retention | The notebook sets `spark.databricks.delta.retentionDurationCheck.enabled=false` for the 0-hour demo — that's expected only in this lab, never in prod |
