"""
AWS Glue (PySpark) job — Delta Lake on S3.

This completes the "all three formats on AWS" set (Iceberg + Hudi already have labs).
It runs the SAME mechanics as the LOCAL Delta notebook (hands_on/lakehouse/01_delta_lake.ipynb)
but on the real AWS stack, to expose the AWS-native truths a local lab hides:

  - Glue writes Delta; ATHENA CANNOT WRITE Delta (read-only) — same asymmetry as Hudi (doc 11).
  - Delta is PATH-BASED: unlike Iceberg it needs no catalog to be a valid table. We register it
    in the Glue Data Catalog *afterwards* (in query.sql) purely so Athena can find it — the table
    is already correct on S3 without any catalog. That's the "path-based vs catalog-based" lesson.

Run as a Glue 4.0 job with job parameter  --datalake-formats delta
(that flag puts the Delta jars on the classpath and wires the Delta SQL extensions;
do NOT also --packages it).
Job parameters expected:  --JOB_NAME, --BUCKET

NOTE: provided unverified — not executed in this environment. Delta options vary slightly across
Glue/Delta versions; if a config is rejected, check the Delta version bundled with your Glue version.
"""
import sys
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from delta.tables import DeltaTable

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET"])
BUCKET = args["BUCKET"]
PATH = f"s3://{BUCKET}/delta/trips/"

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
# --datalake-formats delta usually sets these; set explicitly so the job is self-contained.
spark.conf.set("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
spark.conf.set("spark.sql.catalog.spark_catalog",
               "org.apache.spark.sql.delta.catalog.DeltaCatalog")

cols = ["trip_id", "city", "fare", "ts"]

# ── v0: initial write → produces Parquet + _delta_log/00...0.json (the log IS the table) ──
v0 = spark.createDataFrame(
    [("t1", "HYD", 100.0, "2026-06-01T09:00"),
     ("t2", "DEL", 200.0, "2026-06-01T10:00"),
     ("t3", "HYD", 150.0, "2026-06-01T11:00")], cols)
v0.write.format("delta").mode("overwrite").save(PATH)

# ── MERGE upsert: t2 fare corrected (UPDATE), t4 new (INSERT) — atomic insert-or-update by key ──
upd = spark.createDataFrame(
    [("t2", "DEL", 250.0, "2026-06-01T12:00"),
     ("t4", "BLR", 300.0, "2026-06-01T13:00")], cols)
dt = DeltaTable.forPath(spark, PATH)
(dt.alias("t")
   .merge(upd.alias("s"), "t.trip_id = s.trip_id")
   .whenMatchedUpdateAll()
   .whenNotMatchedInsertAll()
   .execute())

# ── DELETE + UPDATE (row-level DML), then time-travel back to v0 ──
dt.delete("trip_id = 't3'")
dt.update("trip_id = 't1'", {"fare": "120.0"})

print("DESCRIBE HISTORY (each commit = a version):")
spark.sql(f"DESCRIBE HISTORY delta.`{PATH}`").select("version", "operation").show(truncate=False)

print("Time travel to version 0 (before the MERGE) — should show original 3 rows, t2 fare=200:")
spark.read.format("delta").option("versionAsOf", 0).load(PATH).orderBy("trip_id").show()

# ── OPTIMIZE (compaction) — bin-pack small files; harmless on toy data, shows the command ──
spark.sql(f"OPTIMIZE delta.`{PATH}`")

# ── Generate a symlink manifest — the OLD way engines read Delta before native support. ──
# Athena engine v3 reads Delta NATIVELY (no manifest needed, see query.sql), but Redshift
# Spectrum and older readers still need this. Knowing both paths is the interview gotcha.
spark.sql(f"GENERATE symlink_format_manifest FOR TABLE delta.`{PATH}`")

print(f"Done. Delta table at {PATH}")
print("  _delta_log/  = the transaction log (JSON commits + checkpoints)")
print("  _symlink_format_manifest/  = manifest for non-native readers")
print("Next: register it in Glue + query from Athena via query.sql")
