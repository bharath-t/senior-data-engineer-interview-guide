-- ============================================================================
-- Apache Iceberg on Athena (engine v3) + Glue Catalog + S3
-- Replace __BUCKET__ first:  sed "s|__BUCKET__|$ICEBERG_BUCKET|g" iceberg.sql > iceberg.generated.sql
-- Run statement-by-statement in the Athena console (workgroup 'primary').
-- ============================================================================

-- ── 1. Hidden partitioning: partition by a TRANSFORM, query the RAW column ──
-- Note: there is no 'dt' column. The partition day(event_ts) lives in metadata.
CREATE TABLE iceberg_lab.events (
  id        bigint,
  user_id   string,
  action    string,
  event_ts  timestamp
)
PARTITIONED BY (day(event_ts))
LOCATION 's3://__BUCKET__/iceberg/events/'
TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'parquet');

INSERT INTO iceberg_lab.events VALUES
  (1,'u1','view',  timestamp '2026-06-01 09:00:00'),
  (2,'u2','click', timestamp '2026-06-01 18:00:00'),
  (3,'u1','view',  timestamp '2026-06-02 10:00:00'),
  (4,'u3','view',  timestamp '2026-06-02 11:00:00');

-- Filter on the raw column -> Iceberg derives the partition and prunes:
SELECT * FROM iceberg_lab.events
WHERE event_ts >= timestamp '2026-06-02 00:00:00'
ORDER BY id;

-- ── 2. Metadata tables: Iceberg internals as queryable tables ───────────────
SELECT partition, record_count, file_count FROM "iceberg_lab"."events$partitions";
SELECT committed_at, snapshot_id, operation FROM "iceberg_lab"."events$snapshots" ORDER BY committed_at;
SELECT file_path, record_count, file_size_in_bytes FROM "iceberg_lab"."events$files";

-- ── 3. MERGE upsert (CDC / SCD building block) ──────────────────────────────
CREATE TABLE iceberg_lab.changes (
  id bigint, user_id string, action string, event_ts timestamp
)
LOCATION 's3://__BUCKET__/iceberg/changes/'
TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'parquet');

INSERT INTO iceberg_lab.changes VALUES
  (3,'u1','BUY',  timestamp '2026-06-02 10:00:00'),   -- update existing
  (7,'u9','view', timestamp '2026-06-03 15:00:00');   -- new insert

MERGE INTO iceberg_lab.events t
USING iceberg_lab.changes s
ON t.id = s.id
WHEN MATCHED THEN UPDATE SET action = s.action, user_id = s.user_id, event_ts = s.event_ts
WHEN NOT MATCHED THEN INSERT (id, user_id, action, event_ts) VALUES (s.id, s.user_id, s.action, s.event_ts);

SELECT * FROM iceberg_lab.events ORDER BY id;   -- id=3 -> BUY, id=7 inserted

-- ── 4. Row-level UPDATE / DELETE ────────────────────────────────────────────
UPDATE iceberg_lab.events SET action = 'view2' WHERE id = 2;
DELETE FROM iceberg_lab.events WHERE id = 1;
SELECT * FROM iceberg_lab.events ORDER BY id;

-- ── 5. Time travel ──────────────────────────────────────────────────────────
-- By timestamp (just before the recent changes):
SELECT * FROM iceberg_lab.events
FOR TIMESTAMP AS OF (current_timestamp - interval '1' minute)
ORDER BY id;

-- By snapshot id: copy the FIRST snapshot_id from the $snapshots query in step 2, then:
-- SELECT * FROM iceberg_lab.events FOR VERSION AS OF <first_snapshot_id> ORDER BY id;

-- ── 6. Schema evolution (field-ID tracked: safe add + rename) ────────────────
ALTER TABLE iceberg_lab.events ADD COLUMNS (device string);
ALTER TABLE iceberg_lab.events CHANGE COLUMN action event_action string;  -- rename
SELECT id, event_action, device FROM iceberg_lab.events ORDER BY id;       -- old rows: device NULL

-- ── 7. Compaction + retention ───────────────────────────────────────────────
OPTIMIZE iceberg_lab.events REWRITE DATA USING BIN_PACK;   -- ~ Delta OPTIMIZE
VACUUM iceberg_lab.events;                                  -- ~ Delta VACUUM (uses table vacuum props)

-- ── 8. Partition evolution (CAVEAT) ─────────────────────────────────────────
-- Iceberg's signature feature: change the partition spec with NO data rewrite.
-- Athena's SQL support for partition-spec evolution has lagged; if the next line
-- errors on your Athena version, do it from Spark (EMR/Glue) instead:
--
--   Spark (Iceberg extensions):
--     ALTER TABLE glue_catalog.iceberg_lab.events ADD PARTITION FIELD hours(event_ts);
--     ALTER TABLE glue_catalog.iceberg_lab.events DROP PARTITION FIELD day(event_ts);
--
-- Try in Athena (may or may not be supported on your engine build):
-- ALTER TABLE iceberg_lab.events SET PARTITION SPEC (hour(event_ts));
