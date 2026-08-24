-- ============================================================================
-- Athena reads of the Delta table the Glue job wrote to S3.
-- Athena READS Delta; it CANNOT WRITE it (writes come from the Glue/Spark job) —
-- the same engine asymmetry as Hudi. Run in workgroup 'primary', engine version 3.
-- Set the Athena result location first (Settings → Query result location).
-- Replace __BUCKET__ with your $DELTA_BUCKET.
-- ============================================================================

-- ── Register the S3 Delta table in the Glue Data Catalog so Athena can see it. ──
-- Athena engine v3 reads Delta NATIVELY: no column list, no SerDe — Athena reads the
-- schema straight from _delta_log. TBLPROPERTIES('table_type'='DELTA') is the magic.
CREATE EXTERNAL TABLE IF NOT EXISTS delta_lab.trips
LOCATION 's3://__BUCKET__/delta/trips'
TBLPROPERTIES ('table_type' = 'DELTA');

-- ── Latest snapshot (merged view): t2 fare=250 (updated), t4 present (inserted),
--    t3 gone (deleted), t1 fare=120 (updated). ──
SELECT trip_id, city, fare FROM delta_lab.trips ORDER BY trip_id;

-- ── Note what you CANNOT do here (try it — it fails): ──
-- Athena cannot write Delta. These error out; the Glue/Spark job owns writes.
--   INSERT INTO delta_lab.trips VALUES ('t9','GOA',99.0,'2026-06-02T00:00');   -- fails
--   MERGE / UPDATE / DELETE on a Delta table in Athena                          -- fails
-- (Contrast: the Iceberg lab does all of these in pure Athena SQL — that's Iceberg's
--  first-class-on-AWS advantage. See hands_on/aws_iceberg/iceberg.sql.)

-- ── Time travel: Athena does NOT expose Delta time travel via SQL. ──
-- You saw versionAsOf=0 in the Glue job's stdout instead. Time-travel-in-SQL is an
-- Iceberg strength on Athena (FOR VERSION AS OF / FOR TIMESTAMP AS OF), not Delta.

-- Inspect the physical layout in S3 to make the concepts concrete:
--   s3://__BUCKET__/delta/trips/_delta_log/                 -- JSON commits (one per version) + checkpoint
--   s3://__BUCKET__/delta/trips/_symlink_format_manifest/   -- manifest for non-native readers (Redshift Spectrum)
--   s3://__BUCKET__/delta/trips/*.parquet                   -- the data files
