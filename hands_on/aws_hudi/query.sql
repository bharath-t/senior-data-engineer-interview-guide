-- ============================================================================
-- Athena reads of the Hudi tables the Glue job created (Athena READS Hudi; it
-- cannot write it — writes come from the Glue/Spark job). Run in workgroup 'primary'.
-- Set the Athena result location first (same idea as the Iceberg lab).
-- ============================================================================

-- ── Copy-on-Write: snapshot query = latest merged view ──────────────────────
-- After the upsert: t2 fare = 250 (updated in place), t4 present (inserted).
SELECT trip_id, city, fare FROM hudi_lab.trips_cow ORDER BY trip_id;

-- ── Merge-on-Read, read-optimized (_ro): base parquet only ──────────────────
-- Faster, but can be slightly stale until compaction merges the log files.
SELECT trip_id, city, fare FROM hudi_lab.trips_mor_ro ORDER BY trip_id;

-- ── Merge-on-Read, real-time (_rt): merges base + log files at read time ─────
-- Always current, costs the merge at query time. Compare _ro vs _rt to SEE the
-- COW/MOR trade-off from doc 11 §6.
SELECT trip_id, city, fare FROM hudi_lab.trips_mor_rt ORDER BY trip_id;

-- Hudi metadata columns are also present on every row (commit time, record key, file):
-- SELECT _hoodie_commit_time, _hoodie_record_key, _hoodie_file_name, trip_id
-- FROM hudi_lab.trips_cow ORDER BY trip_id;
