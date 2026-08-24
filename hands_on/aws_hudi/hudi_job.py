"""
AWS Glue (PySpark) job — Apache Hudi on S3, synced to the Glue Data Catalog.

Demonstrates the two things only Hudi shows well (doc 11 §5, §6):
  - record-level upsert (the index finds existing keys fast)
  - Copy-on-Write vs Merge-on-Read storage types

Run as a Glue 4.0 job with job parameter  --datalake-formats hudi
(that flag is what puts the Hudi jars on the classpath; do NOT also --packages it).
Job parameters expected:  --JOB_NAME, --BUCKET
"""
import sys
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET"])
BUCKET = args["BUCKET"]
DB = "hudi_lab"

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
spark.conf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
spark.conf.set("spark.sql.hive.convertMetastoreParquet", "false")


def hudi_opts(table, table_type):
    """Common Hudi write options, incl. sync to the Glue Catalog (Glue = Hive metastore)."""
    return {
        "hoodie.table.name": table,
        "hoodie.datasource.write.recordkey.field": "trip_id",     # primary key (record-level index)
        "hoodie.datasource.write.precombine.field": "ts",          # tie-breaker on duplicate keys
        "hoodie.datasource.write.partitionpath.field": "city",
        "hoodie.datasource.write.table.type": table_type,          # COPY_ON_WRITE | MERGE_ON_READ
        "hoodie.datasource.write.operation": "upsert",             # the Hudi specialty
        "hoodie.datasource.write.hive_style_partitioning": "true",
        # --- sync to Glue Data Catalog so Athena can read it ---
        "hoodie.datasource.hive_sync.enable": "true",
        "hoodie.datasource.hive_sync.mode": "hms",
        "hoodie.datasource.hive_sync.database": DB,
        "hoodie.datasource.hive_sync.table": table,
        "hoodie.datasource.hive_sync.partition_fields": "city",
        "hoodie.datasource.hive_sync.partition_extractor_class":
            "org.apache.hudi.hive.MultiPartKeysValueExtractor",
        "path": f"s3://{BUCKET}/hudi/{table}/",
    }


cols = ["trip_id", "city", "fare", "ts"]
v1 = spark.createDataFrame(
    [("t1", "HYD", 100.0, "2026-06-01T09:00"),
     ("t2", "DEL", 200.0, "2026-06-01T10:00"),
     ("t3", "HYD", 150.0, "2026-06-01T11:00")], cols)

# upsert batch: t2 fare corrected (UPDATE via key), t4 new (INSERT) — index locates t2 without a scan
upd = spark.createDataFrame(
    [("t2", "DEL", 250.0, "2026-06-01T12:00"),
     ("t4", "BLR", 300.0, "2026-06-01T13:00")], cols)

# ── Copy-on-Write: each upsert rewrites the affected file group; fast reads ──
v1.write.format("hudi").options(**hudi_opts("trips_cow", "COPY_ON_WRITE")).mode("overwrite").save()
upd.write.format("hudi").options(**hudi_opts("trips_cow", "COPY_ON_WRITE")).mode("append").save()

# ── Merge-on-Read: upserts append row-based log files next to base parquet ──
# Hive-sync creates TWO Athena tables: trips_mor_ro (read-optimized) + trips_mor_rt (real-time)
v1.write.format("hudi").options(**hudi_opts("trips_mor", "MERGE_ON_READ")).mode("overwrite").save()
upd.write.format("hudi").options(**hudi_opts("trips_mor", "MERGE_ON_READ")).mode("append").save()

print(f"Done. Glue DB '{DB}' now has: trips_cow, trips_mor_ro, trips_mor_rt")
print(f"Inspect S3: s3://{BUCKET}/hudi/  -> note .hoodie/ timeline, and .log files under trips_mor/")
