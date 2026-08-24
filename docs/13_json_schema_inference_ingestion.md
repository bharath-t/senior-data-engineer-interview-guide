# 13 — JSON Schema Inference & Evolving-Schema Ingestion (raw → bronze)

> **How to use this doc:** This is the *"a source keeps changing its JSON shape — how does your pipeline not break?"* question, answered as your real design: **land raw JSON immutably, then an ingestion job reads it, reconciles the schema with the table's current schema, writes typed Parquet to bronze, and evolves the Glue catalog table.** The "raw JSON" here is almost always **the output of an API pull** (paginated REST/GraphQL responses landed to S3 — see [04 §API calls](04_python_for_data_engineers.md)), so the doc covers **both paths**: §2A parses when you **already know the schema** (you have the API contract — the common, cheaper case), §2B **infers** it when the source won't give you one. The Glue-catalog side is the easy half; the meat is the **ingestion job that turns raw JSON into typed Parquet correctly** (known-schema `from_json`, inference rules, the corrupt-record path, the recursive schema-merge with type widening, and why additive evolution is safe on Athena). Read the keyword table, then §2–§6 in order. §8 is the hands-on. §9 is the spoken interview answer.

---

> ### THE GOLDEN RULE
> **Never infer a schema and write it in the same breath as if it were final.** Evolving-schema ingestion is a *three-step contract*: **(1)** raw is append-only and schema-on-read — it can hold anything; **(2)** the job infers the incoming batch's schema and **reconciles it against the table's existing schema** (widen, add, never silently drop); **(3)** bronze Parquet + the Glue table are the *conformed, superset* schema. The reconciliation step in the middle is the whole game — inference alone gives you a schema that's correct for *this batch* and wrong for the table.

---

> **How this doc relates to the others:** [04 §7.1](04_python_for_data_engineers.md#71-flatten-arbitrarily-nested-json) flattens nested JSON *by hand in Python* (the coding-round version); this doc does it *at scale in Spark* (the design/ingestion version). [11 §7](11_lakehouse_table_formats.md) covers schema evolution **inside a table format** (Delta/Iceberg `mergeSchema`, the transaction log) — that's the managed-table path; this doc is the **plain-Parquet + Glue-Catalog** path you run when bronze is Hive-style Parquet, not a lakehouse table. [14 §Glue](14_aws_refresher.md) is the service reference for Glue/Athena. [12](12_streaming_and_realtime.md) handles the streaming-schema case (schema registry, `from_json` with a fixed contract). Use *this* doc for **batch/micro-batch file ingestion where the source owns the schema and changes it without telling you.**

---

## Table of Contents

1. [Keywords — Quick Reference](#keywords--quick-reference)
2. [Why raw and bronze are separate layers](#1-why-raw-and-bronze-are-separate-layers)
3. [Reading raw JSON — known schema (§2A) vs inference (§2B)](#2-reading-raw-json--known-schema-vs-inference)
4. [Merging the inferred schema with the table's schema](#3-merging-the-inferred-schema-with-the-tables-schema)
5. [Writing typed Parquet to bronze](#4-writing-typed-parquet-to-bronze)
6. [Evolving the Glue Catalog table](#5-evolving-the-glue-catalog-table)
7. [The full ingestion job](#6-the-full-ingestion-job-end-to-end)
8. [Hard cases & gotchas](#7-hard-cases--gotchas)
9. [Hands-on: two-batch evolution drill](#8-hands-on-two-batch-evolution-drill)
10. [Sample interview questions](#9-sample-interview-questions)

---

## Keywords — Quick Reference

| Keyword | One-line definition |
|---|---|
| **Schema-on-read** | Data is stored raw (JSON); the schema is applied at query/parse time. Raw layer. |
| **Schema-on-write** | Schema is fixed at write time; data is stored typed & columnar (Parquet). Bronze layer. |
| **Schema inference** | Spark scans JSON records and derives a `StructType` (types + nesting) when no schema is supplied. |
| **`samplingRatio`** | Fraction of JSON records Spark reads to infer — trades inference cost for the risk of missing rare fields. |
| **PERMISSIVE / `_corrupt_record`** | Default JSON parse mode: malformed records go to a corrupt-record column instead of failing the job. |
| **Schema merge (union)** | Combining two `StructType`s into a superset: add new fields, keep old, **widen** conflicting types. |
| **Type widening** | Promote a field to the tightest common type (`int→long→double→decimal→string`) instead of failing. |
| **`mergeSchema` (Parquet read)** | Spark option that unions Parquet footers across files — **unions columns but does NOT widen types; errors on conflict.** |
| **Read-by-name** | Athena/Glue read Parquet columns by **name**, not position → missing columns return `NULL`, so *additive* evolution is safe. |
| **`enableUpdateCatalog`** | Glue ETL sink option that auto-adds new columns to the Glue table on write (`updateBehavior=UPDATE_IN_DATABASE`). |
| **Additive-only evolution** | The safe class of change: add columns / widen types. Renames & drops need a mapping — they lose data if inferred blindly. |

---

## 1. Why raw and bronze are separate layers

The split exists **only for the sources whose schema you don't control** (3rd-party APIs, partner feeds, upstream apps that ship without notice). For a stable internal source you'd skip straight to typed bronze.

**Where the raw JSON comes from.** In practice it's an **API pull**: a job paginates a REST/GraphQL endpoint (auth, cursor/offset pagination, retries — [04 §API calls](04_python_for_data_engineers.md)) and writes each page's response body to `raw/` as JSON — one object per line (NDJSON) is ideal so Spark reads it record-parallel. So "ingest the raw" = "read what the API gave us." The key question this doc answers is: **do we know that API's schema up front, or not?** If the API has a published contract (OpenAPI/Swagger, a typed SDK, a stable response you've mapped), use the **known-schema path (§2A)** — it's faster and safer. If it's undocumented or drifts unannounced, **infer (§2B)**. Most real pipelines are a hybrid: known schema for the fields you depend on, tolerant of extras.

| | **Raw** | **Bronze** |
|---|---|---|
| Format | JSON, exactly as received (byte-for-byte) | Parquet, typed & columnar |
| Schema | **on-read** — none enforced | **on-write** — a conformed `StructType`, cataloged in Glue |
| Mutability | **immutable, append-only** (partitioned by `ingest_date`) | rewritten/appended by the ingestion job |
| Purpose | replay/audit source of truth; you can **re-derive bronze from scratch** if the job had a bug | first *queryable* layer; feeds silver/gold |
| If schema changes | nothing breaks — raw holds anything | the job reconciles, then evolves the table |

**Why keep raw at all** (the senior point): raw is your **replay buffer**. If your inference logic mishandles a new field, or you widen a type wrong, you fix the job and **re-run bronze from raw** — no data lost. Without raw, a bad inference decision is permanent. Raw is cheap (S3, compressed JSON, lifecycle-to-Glacier after N days); the safety it buys is large.

**Idempotency & partitioning.** Land raw under `s3://.../raw/<source>/ingest_date=YYYY-MM-DD/` and write bronze under the same partition scheme. The job is then **idempotent per partition**: reprocessing a date overwrites exactly that partition (`replaceWhere` / `partitionOverwriteMode=dynamic`), so a re-run is safe.

---

## 2. Reading raw JSON — known schema vs inference

Two ways to turn the API's JSON into a typed DataFrame. **Prefer 2A whenever you have the contract** — it's cheaper (no full scan), stable (types don't shift with the batch), and self-documenting. Fall back to 2B (§2B) when the source won't give you a schema.

### 2A — When you already know the schema (the API contract)

You have the API's contract (OpenAPI/Swagger, a typed SDK, or you've mapped a stable response). Declare the `StructType` **explicitly** and apply it — Spark never scans to infer, so there's no full-pass cost and the column types are fixed by *you*, not by whatever this batch happened to contain.

**Define the schema once** (keep it in code or a versioned sidecar so it's reviewable):

```python
from pyspark.sql.types import (StructType, StructField, StringType, LongType,
                               DoubleType, TimestampType, ArrayType, BooleanType)

ORDER_SCHEMA = StructType([
    StructField("id",         LongType(),   False),
    StructField("amount",     DoubleType(), True),
    StructField("currency",   StringType(), True),
    StructField("created_at", TimestampType(), True),
    StructField("user", StructType([                      # nested object
        StructField("id",   LongType(),   True),
        StructField("tier", StringType(), True),
    ]), True),
    StructField("items", ArrayType(StructType([           # array of objects
        StructField("sku", StringType(),  True),
        StructField("qty", LongType(),    True),
    ])), True),
    StructField("_corrupt_record", StringType(), True),   # keep the corrupt sink
])
```

**Path 1 — reading landed JSON files with the known schema** (the batch case: API responses already written to `raw/`):

```python
typed = (spark.read
    .schema(ORDER_SCHEMA)                    # <-- no inference; Spark applies THIS
    .option("mode", "PERMISSIVE")            # extra API fields are dropped; missing ones become null
    .option("columnNameOfCorruptRecord", "_corrupt_record")
    .json("s3://bucket/raw/orders/ingest_date=2026-07-15/"))
```

**Path 2 — parsing an API response you already hold in memory** (e.g. straight from `requests`, before/without landing to files) with `from_json`:

```python
import requests
from pyspark.sql import functions as F

pages = [requests.get(url, params={"cursor": c}, headers=auth).text for c in cursors]  # each = JSON text
df = (spark.createDataFrame([(p,) for p in pages], ["body"])          # one row per API page
        .select(F.from_json("body", ORDER_SCHEMA).alias("o"))         # parse against the contract
        .select("o.*"))                                                # explode struct to columns
```

`from_json` is also how you parse a **JSON string column** that arrives inside another feed (a Kafka `value`, a DB column of JSON) — same call, same schema. (This is the [07 §Structured Streaming](07_spark_internals.md) `from_json` pattern; here the schema is your API contract.)

**What the known-schema path buys you — and its one sharp edge:**

- **No full scan** → fast and cheap even on huge raw; the job cost is just the read.
- **Types are pinned by you** → no "batch ordering pins the wrong type" trap (§7). `amount` is `double` because you said so, even if this batch happens to be all integers.
- **Extra fields the API adds are silently dropped**, missing fields become `null` — the contract holds, the job doesn't break on additive API changes. **The edge:** because extras are dropped *silently*, a genuinely useful new field goes unnoticed until someone updates the schema. So even on the known path, run a **cheap drift check** — infer the schema of a small sample and diff it against `ORDER_SCHEMA`; log/alert when the API adds fields, then decide whether to add them:

```python
sample = spark.read.option("samplingRatio", "0.01").json(raw_path).schema
extra  = {f.name for f in sample} - {f.name for f in ORDER_SCHEMA}
if extra:
    log_schema_drift(source="orders", new_fields=extra)   # alert; add to schema next release
```

- **Bad rows still land in `_corrupt_record`** (you kept it in the schema) → dead-letter them exactly as in §2B.

> **Rule of thumb:** known-schema parse for the fields you *depend on* (fast, stable, contract-enforced) **+** a lightweight drift check so the API can't add something important without you noticing. That hybrid is the senior answer — you get the speed of a fixed schema without going blind to change.

### 2B — When you don't know the schema: inference

`spark.read.json(path)` with **no** `.schema(...)` triggers inference. Use this when the source is undocumented or drifts without notice.

```python
raw = (spark.read
    .option("mode", "PERMISSIVE")                 # default — don't fail the batch on one bad row
    .option("columnNameOfCorruptRecord", "_corrupt_record")
    .option("multiLine", "false")                 # true only if each file is ONE pretty-printed JSON
    # .option("samplingRatio", "1.0")             # see the cost note below
    .json("s3://bucket/raw/orders/ingest_date=2026-07-15/"))

inferred = raw.schema                             # a StructType — this is what we reconcile
```

### How inference actually works

- **It's a full pass by default.** To infer, Spark reads **every record** in the input (a whole distributed job) to find the tightest type for each field and the full set of fields. On large raw this is a real cost — see mitigations below.
- **Type resolution is "tightest common type."** Within the scanned records Spark picks the narrowest type that fits every value of a field. JSON has no type tags, so:
  - integers → `LongType` (not `IntegerType` — JSON gives you no width)
  - decimals / scientific → `DoubleType`
  - a field that is `5` in one record and `"5"` in another → **`StringType`** (falls back to string when numeric+string collide)
  - nested objects → `StructType`; arrays → `ArrayType(elementType)`; arrays of objects → `ArrayType(StructType(...))`
- **All-null / absent fields are a trap.** A field that is `null` in every scanned record infers as `StringType` (older Spark: `NullType`, which **can't be written to Parquet** and will blow up the write). Either way you get a *guessed* type that a later batch may contradict — this is exactly why the merge step (§3) has to widen rather than trust the first batch.
- **Ragged records are fine.** Missing keys don't error — they just widen the inferred field set to the union across records, with `null` where absent. This is the property that makes JSON forgiving to ingest.

### The corrupt-record path

In `PERMISSIVE` mode a record Spark can't parse (truncated line, not-JSON) doesn't fail the job — its raw text lands in `_corrupt_record` and the typed columns are `null`. **You only capture it if `_corrupt_record` is in the schema.** Route it to a dead-letter partition and alert on count:

```python
bad = raw.where(F.col("_corrupt_record").isNotNull())
if bad.head(1):
    (bad.select("_corrupt_record")
        .write.mode("append")
        .json("s3://bucket/deadletter/orders/ingest_date=2026-07-15/"))
    # emit a metric: corrupt_record_count — alert if > threshold
good = raw.where(F.col("_corrupt_record").isNull()).drop("_corrupt_record")
```

> `DROPMALFORMED` silently discards bad rows (you lose the audit trail); `FAILFAST` throws on the first bad row (too brittle for partner feeds). **PERMISSIVE + dead-letter** is the senior default: process the good rows, quarantine the bad, alert, and never drop silently.

### Cost mitigations for inference on large raw

The full-scan inference is the expensive part. Options, roughly in order of preference:

1. **`samplingRatio` < 1.0** — infer from a fraction. *Risk:* a rare field present in 0.1% of records is missed, so it won't appear in bronze until a later batch happens to sample it. Only safe when field presence is dense.
2. **Persist the last-known schema** and only *re-infer to detect drift* — read the schema JSON from a sidecar (`s3://.../bronze/orders/_schema/latest.json`), apply it with `.schema(known)`, and separately sample a small slice for new fields. Fast path when the schema is stable (the common case).
3. **Cache the inferred schema per batch** so you don't infer twice (once to inspect, once to read). Infer once → `StructType` → `.schema(inferred).json(path)` for the typed read.

```python
# read schema back from a sidecar to skip inference on the stable path
from pyspark.sql.types import StructType
known = StructType.fromJson(json.loads(read_s3_text(".../_schema/latest.json")))
typed = spark.read.schema(known).option("mode","PERMISSIVE").json(path)
```

---

## 3. Merging the inferred schema with the table's schema

Inference gives you a schema correct **for this batch**. The table needs the **superset across all batches**. Do **not** rely on Spark's `mergeSchema` read option for this — it unions columns but **fails on type conflicts** (an `int` field that became a `string` next month errors the whole read). Write an explicit recursive merge that **widens** instead of failing.

```python
from pyspark.sql.types import (StructType, StructField, ArrayType,
                               LongType, DoubleType, DecimalType, StringType, DataType)

# widening ladder — lower index is narrower; conflicting types promote to the max, string is the sink
_LADDER = [LongType, DoubleType, DecimalType, StringType]

def _widen(a: DataType, b: DataType) -> DataType:
    if a == b:
        return a
    if isinstance(a, StructType) and isinstance(b, StructType):
        return merge_struct(a, b)
    if isinstance(a, ArrayType) and isinstance(b, ArrayType):
        return ArrayType(_widen(a.elementType, b.elementType), True)
    ra = next((i for i, t in enumerate(_LADDER) if isinstance(a, t)), None)
    rb = next((i for i, t in enumerate(_LADDER) if isinstance(b, t)), None)
    if ra is not None and rb is not None:
        return _LADDER[max(ra, rb)]()        # e.g. Long + Double -> Double; anything + String -> String
    return StringType()                       # incompatible (struct vs scalar) -> stringify, don't fail

def merge_struct(old: StructType, new: StructType) -> StructType:
    """Superset of two StructTypes. Add new fields, keep old, widen conflicts, recurse into nesting."""
    fields = {f.name: f.dataType for f in old.fields}
    for f in new.fields:
        fields[f.name] = _widen(fields[f.name], f.dataType) if f.name in fields else f.dataType
    # every field nullable=True: a field absent from one batch must be null-able in the table
    return StructType([StructField(n, t, True) for n, t in fields.items()])
```

**What the merge encodes (the reconciliation contract):**

| Change in the new batch | Merge result | Why |
|---|---|---|
| **New field** appears | added to the superset | additive — safe |
| **Field disappears** | kept, becomes `null` for this batch | never drop; old data still has it |
| **Type widens** (`int`→`double`) | promoted to the wider type | lossless |
| **Type conflicts** (`int`↔`string`, struct↔scalar) | promoted to `string` (or → dead-letter, your call) | don't fail the batch; stringify + flag |
| **Rename** (`user_id`→`userId`) | looks like *drop old + add new* | **data-loss trap** — see §7; needs an explicit alias map, not blind inference |

After merging, **conform the batch DataFrame to the merged schema** before writing so every Parquet file for this table has consistent types (add missing columns as typed `null`s, cast widened ones):

```python
def conform(df, target: StructType):
    cols = []
    for f in target.fields:
        if f.name in df.columns:
            cols.append(F.col(f.name).cast(f.dataType).alias(f.name))
        else:
            cols.append(F.lit(None).cast(f.dataType).alias(f.name))   # backfill missing as typed null
    return df.select(*cols)
```

---

## 4. Writing typed Parquet to bronze

```python
(conform(good, merged)
    .withColumn("ingest_date", F.lit("2026-07-15"))
    .write
    .mode("overwrite")                              # per-partition overwrite = idempotent re-runs
    .option("partitionOverwriteMode", "dynamic")    # only touch the partitions in this batch
    .partitionBy("ingest_date")
    .parquet("s3://bucket/bronze/orders/"))
```

Points that matter:

- **Column order is irrelevant to Athena.** Athena/Glue read Parquet **by column name** (`parquet.column.index.access=false`, the default) — so files written before a column existed simply return `NULL` for it, and files with columns in a different order still map correctly. **This is the property that makes additive evolution work with plain Parquet.** (Contrast: a raw Parquet reader keyed by *position* would misalign — but the Glue SerDe isn't.)
- **`partitionOverwriteMode=dynamic`** makes a re-run overwrite only the `ingest_date` partitions present in the batch, not the whole table — the idempotency lever.
- **Small files:** JSON micro-batches → many tiny Parquet files. Coalesce to a sane count (`~128–256 MB` target) with `.repartition()`/`.coalesce()` before write, or run a periodic compaction job. (See [11 §9](11_lakehouse_table_formats.md).)
- **Compression:** Snappy default; fine. ZSTD if storage-bound.

---

## 5. Evolving the Glue Catalog table

Bronze Parquet now has the superset schema; the Glue table must match so Athena/Redshift-Spectrum see the new columns. Two paths:

### Path A — explicit `boto3` `update_table` (the controllable one)

This matches "alter the bronze Glue catalog table." Compute the merged `StructType`, convert to Glue columns, and update the table definition. Because Athena reads by name, you only ever **add** columns (and change a type to a wider one); existing Parquet files stay valid.

```python
import boto3

_SPARK_TO_GLUE = {"LongType": "bigint", "DoubleType": "double", "StringType": "string",
                  "BooleanType": "boolean", "TimestampType": "timestamp"}

def spark_type_to_glue(dt) -> str:
    tn = type(dt).__name__
    if tn == "StructType":
        return "struct<" + ",".join(f"{f.name}:{spark_type_to_glue(f.dataType)}" for f in dt.fields) + ">"
    if tn == "ArrayType":
        return f"array<{spark_type_to_glue(dt.elementType)}>"
    if tn == "DecimalType":
        return f"decimal({dt.precision},{dt.scale})"
    return _SPARK_TO_GLUE.get(tn, "string")

def sync_glue_table(db, table, merged: StructType, partition_keys=("ingest_date",)):
    glue = boto3.client("glue")
    tbl = glue.get_table(DatabaseName=db, Name=table)["Table"]
    cols = [{"Name": f.name, "Type": spark_type_to_glue(f.dataType)}
            for f in merged.fields if f.name not in partition_keys]
    sd = {**tbl["StorageDescriptor"], "Columns": cols}
    glue.update_table(DatabaseName=db, TableInput={
        "Name": table,
        "StorageDescriptor": sd,
        "PartitionKeys": [{"Name": k, "Type": "string"} for k in partition_keys],
        "TableType": tbl.get("TableType", "EXTERNAL_TABLE"),
        "Parameters": tbl.get("Parameters", {}),
    })
```

> **Only add / widen.** If you ever *remove* a column from the Glue definition, Athena stops surfacing data that's still in the old Parquet files — a silent read regression. The merge in §3 never drops, so the Glue sync never needs to.

### Path B — Glue-native `enableUpdateCatalog` (the shortcut)

If the job runs as a **Glue ETL job** writing a `DynamicFrame`, Glue can update the catalog for you — it adds new columns automatically:

```python
sink = glueContext.getSink(
    path="s3://bucket/bronze/orders/", connection_type="s3",
    partitionKeys=["ingest_date"],
    enableUpdateCatalog=True, updateBehavior="UPDATE_IN_DATABASE")
sink.setCatalogInfo(catalogDatabase="bronze", catalogTableName="orders")
sink.setFormat("glueparquet")
sink.writeFrame(dynamic_frame)
```

*Limits:* it handles **adding** columns and partitions well; it's weaker on type changes and nested restructuring, and it's Glue-ETL-only. Path A (explicit `update_table`) gives you full control and works from any Spark (EMR, Glue, local) — prefer it when you're already computing the merged schema yourself.

### What to avoid

- **A Glue Crawler as the evolution mechanism.** Crawlers re-infer from the files, can **merge sibling schemas in surprising ways** (combine incompatible types to `string`, or split a table), run on a schedule (lag), and cost per run. Fine for discovery/bootstrap; **don't** put an uncontrolled crawler in the critical path of a schema you're managing deterministically.
- **`ALTER TABLE ADD COLUMNS` via Athena** works but is DDL you'd have to generate and diff yourself — `update_table` from the merged `StructType` is cleaner and handles nested types.

---

## 6. The full ingestion job (end-to-end)

Putting §2–§5 together — the shape of the actual job:

```python
def ingest(spark, source, ingest_date, db="bronze"):
    raw_path    = f"s3://bucket/raw/{source}/ingest_date={ingest_date}/"
    bronze_path = f"s3://bucket/bronze/{source}/"

    # 1. read raw JSON (+ capture corrupt records)
    #    KNOWN-SCHEMA path: .schema(ORDER_SCHEMA)  -> no scan, types pinned, run a drift check (§2A)
    #    INFERENCE path (below): source has no contract (§2B)
    raw = (spark.read.option("mode", "PERMISSIVE")
                     .option("columnNameOfCorruptRecord", "_corrupt_record")
                     .json(raw_path))
    quarantine_corrupt(raw, source, ingest_date)          # dead-letter + metric
    good = raw.where(F.col("_corrupt_record").isNull()).drop("_corrupt_record")
    incoming = good.schema

    # 2. reconcile with the table's current schema
    existing = load_existing_schema(db, source)           # from Glue, or the _schema sidecar
    merged   = merge_struct(existing, incoming) if existing else incoming

    # 3. conform + write typed Parquet (idempotent per partition)
    (conform(good, merged)
        .withColumn("ingest_date", F.lit(ingest_date))
        .write.mode("overwrite")
        .option("partitionOverwriteMode", "dynamic")
        .partitionBy("ingest_date")
        .parquet(bronze_path))

    # 4. evolve the catalog to the superset schema
    if merged != existing:
        sync_glue_table(db, source, merged)
        save_schema_sidecar(db, source, merged)           # fast-path for next run
        log_schema_change(source, existing, merged)       # observability: what evolved, when
```

The four steps map exactly to your design: **infer from raw → merge → write Parquet → alter Glue.** The two additions worth naming in an interview are the **dead-letter quarantine** (step 1) and **logging the schema delta** (step 4) — they're what makes drift *observable* instead of silent.

---

## 7. Hard cases & gotchas

- **Renames = drop + add (data loss).** Inference can't know `user_id`→`userId` is a rename; it sees an old column going null and a new one appearing. Downstream, the history splits across two columns. **Fix:** keep an explicit alias map (`{"userId": "user_id"}`) applied *before* inference, or `COALESCE(userId, user_id)` in silver. Blind inference will not save you here — call this out.
- **Type drift across batches** (`amount` is `int` in Jan, `"12.50"` string in Feb). The §3 widen promotes to `string`; then silver casts with `try_cast` and dead-letters the un-castable. Don't let one batch's type silently redefine the column — widen, flag, decide downstream.
- **All-null field infers wrong.** First batch has `discount: null` everywhere → inferred `string`; a later batch sends `discount: 4.5` → widen `string`+`double` = `string`. You've stringified a number because of batch ordering. **Mitigation:** maintain the persisted schema and treat all-null inferences as "unknown, don't pin the type yet," or override known fields from a partial contract.
- **Inference cost on huge raw.** Full-scan inference can dominate the job. Use the persisted-schema fast path (§2 mitigation 2): apply the known schema, sample a slice for drift, only re-infer fully when drift is detected.
- **Deeply nested / arrays of structs.** Inference handles them, but bronze-as-flat-columns may not want a 6-level struct. Decide the **explode vs keep-nested** policy per source ([04 §7.1](04_python_for_data_engineers.md#71-flatten-arbitrarily-nested-json) is the by-hand version; in Spark it's `explode()` + `col.*`). Keeping the struct in bronze and flattening in silver is often cleaner.
- **`mergeSchema` read option ≠ your merge.** `spark.read.option("mergeSchema","true").parquet()` unions Parquet **footers** across files but **errors on incompatible types** and doesn't widen — it's for reading files you already wrote, not for reconciling an evolving source. Your §3 merge is what handles conflict.
- **When to NOT infer at all.** If you *can* get a contract (schema registry, Avro/Protobuf, an OpenAPI spec), **enforce it** — inference is a fallback for sources that won't give you one. And on **Databricks/Spark 4**, the **`VARIANT`** type lets you land semi-structured data without pinning a schema and query it with `variant_get`, deferring the typing decision entirely — a legitimate alternative to inferring-into-Parquet when the shape is truly wild. (See [14 §semi-structured](14_aws_refresher.md), [11](11_lakehouse_table_formats.md).)

---

## 8. Hands-on: two-batch evolution drill

Runnable locally (`pyspark`), no AWS. Proves the loop: **batch 1 sets the schema, batch 2 adds a field and widens a type, the merge produces the superset, and both batches read back cleanly.**

```python
from pyspark.sql import SparkSession, functions as F
spark = SparkSession.builder.master("local[*]").appName("json-evolve").getOrCreate()

# --- batch 1: amount is an int, no "channel" field
b1 = ['{"id":1,"amount":10,"user":{"id":7}}',
      '{"id":2,"amount":20,"user":{"id":8}}']
# --- batch 2: amount now decimal (widen long->double), new top-level "channel", user gains "tier"
b2 = ['{"id":3,"amount":12.5,"channel":"web","user":{"id":9,"tier":"gold"}}']

s1 = spark.read.json(spark.sparkContext.parallelize(b1)).schema
s2 = spark.read.json(spark.sparkContext.parallelize(b2)).schema
print("batch1:", s1.simpleString())     # ...amount:bigint...  no channel
print("batch2:", s2.simpleString())     # ...amount:double, channel:string, user has tier

merged = merge_struct(s1, s2)            # from §3
print("merged:", merged.simpleString())  # amount:double, channel:string, user:{id,tier}
# assert every batch1 row still reads: channel/tier come back NULL, amount widened to double
```

**What to observe:** `merged` has `amount:double` (widened, not failed), `channel:string` (added), `user.tier` (nested add) — and re-reading batch 1 conformed to `merged` returns `NULL` for `channel`/`tier`. That NULL-by-name behavior is exactly what Athena does on the real Parquet.

> **Want the AWS version?** I can scaffold a `hands_on/json_ingest/` lab — a Glue/local PySpark job that lands JSON in S3 raw, infers + merges, writes bronze Parquet, and calls `update_table`, then queries both batches in Athena to show the evolved columns. Say the word and I'll build it (mirrors the `aws_iceberg`/`aws_hudi` setup, well under $1).

---

## 9. Sample interview questions

**Q: A partner sends you JSON that changes shape every few weeks — new fields, occasionally a field's type changes. How do you ingest it so nothing breaks?**
> Land it raw and immutable first — schema-on-read, partitioned by ingest date — so the pipeline can *accept anything* and I can replay. A batch job then infers the incoming schema with Spark, but I never trust that as final: I **reconcile it against the table's current schema** — add new fields, keep vanished ones as null, and **widen** conflicting types (`int→double→string`) rather than fail. I conform the batch to that superset, write typed Parquet to bronze, and evolve the Glue table to match — additive only, which is safe because Athena reads Parquet by column *name*, so old files just return null for new columns. Bad records go to a dead-letter with an alert; every schema change is logged. If the type conflict is real (a number arriving as a string), it widens to string and silver `try_cast`s + quarantines the rest — I don't let one batch silently redefine a column.

**Q: Why not just point a Glue Crawler at the raw JSON and let it build the table?**
> A crawler is fine to *bootstrap* or discover, but as the evolution mechanism in the critical path it's risky: it re-infers from files, can merge sibling schemas in surprising ways (collapsing types to string, or splitting the table), runs on a schedule so there's lag, and it's not deterministic with my pipeline. I'd rather compute the merged schema in the job and `update_table` explicitly — I control exactly which columns get added and can log the delta.

**Q: What's the danger with schema *inference* specifically?**
> It's correct for the batch it sees, not the table. Two traps: an **all-null field** infers to string (or NullType, which won't even write to Parquet), so batch ordering can pin the wrong type; and a **rename** looks like a drop-plus-add, splitting a column's history. Inference has to be paired with a persisted/merged schema and, for renames, an explicit alias map — inference alone will quietly corrupt the table.

**Q: When would you skip inference entirely?**
> Whenever I can get a contract. If the source publishes Avro/Protobuf against a schema registry, or an OpenAPI spec, I enforce that schema with `from_json`/an explicit `StructType` — inference is the fallback for sources that won't give me one. On Databricks/Spark 4 I might also land it as `VARIANT` and defer typing, if the shape is genuinely unpredictable.

---

> **One-line takeaway:** *Raw absorbs any shape; the job infers the batch, **merges it into the table's superset** (add / widen / never drop), writes name-addressable Parquet, and evolves Glue additively — with dead-letter + a logged schema delta so drift is visible, not silent.*
