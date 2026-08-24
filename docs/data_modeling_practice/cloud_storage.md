# Data Modeling Practice — Cloud Storage (Google Drive, Dropbox, personal vault apps)

Quick-drill format: scope → clarify → who/what/when/where → facts (grain first) → dims → gotcha.
Companion to [02 — Data Modeling](../02_data_modeling.md).

## 1. Scope

Default: **file storage + sharing analytics** — upload, download, share, delete, restore,
quota usage. Exclude the sync-conflict-resolution engine and the client-side file-watcher
protocol unless asked; those are systems-design, not data-modeling, territory.

## 2. Clarifying questions

- Personal accounts only, or also team/shared-drive ownership (a file can belong to a Page/
  Team, not just a user — affects `dim_owner`)?
- Is file **versioning** in scope (restore to a prior version)?
- Sync-across-devices activity in scope, or just the storage/sharing layer?
- "Vault"-style apps: is encryption/access-audit a required analytics surface (compliance
  logging of every access), or standard usage analytics only?

## 3. Who / what / when / where

| | |
|---|---|
| Who | user/account, owner (user or team) |
| What | upload, download, share, delete, restore-version, permission-change |
| When | created_at, modified_at, accessed_at |
| Where | folder path, device (upload source) |

## 4. Facts — grain first

- **`fct_file_event`** — grain: one row per file action (upload/download/share/delete/rename).
  Mostly factless — the event itself is the signal, used for activity/audit and usage
  analytics, not for a numeric measure.
- **`fct_storage_snapshot`** — a **periodic snapshot fact**, grain: one row per user per day.
  Measures: total_bytes_used, file_count, quota_pct_used. Say this term explicitly — this is
  the textbook periodic-snapshot use case (doc 02's fact-table taxonomy), and it's the reason
  you don't compute "current storage used" by summing `fct_file_event` history at query time —
  that's a full-table scan for a number that should be O(1) to look up.
- **`fct_sharing`** — grain: one row per share grant `(file_id, shared_with_user_id,
  permission_level, granted_at, revoked_at)`. This is a many-to-many-with-time-validity bridge
  table (file ↔ user), same pattern as [02 §4](../02_data_modeling.md#4-bridge-tables--many-to-many-with-time-validity)
  — `revoked_at IS NULL` means the share is still active.

## 5. Dimensions

`dim_user` (SCD2 — plan tier), `dim_folder`, `dim_device`. **`dim_file` deliberately does NOT
carry version history as SCD2** — see gotcha.

## 6. Cardinality

user 1 : N files · file 1 : N versions · file 1 : N active shares (many-to-many via
`fct_sharing`) · user 1 : 1 `fct_storage_snapshot` row per day.

## 7. The gotcha to say unprompted

**File versioning is not a slowly-changing-dimension problem, even though it looks like one.**
SCD2 exists for *attributes that change on an entity that's otherwise the same row* (a
customer's address). A file version is a **new artifact** — different size, different
checksum, independently restorable, independently queryable ("show me every version created
this week" is a real query pattern, not a historical-audit afterthought). Model it as its own
table (`dim_file_version` or `fct_file_version_created` if you want to count/measure version
creation events) rather than overloading SCD2 semantics that were built for something else.
Naming this distinction unprompted is the senior signal — the junior answer reflexively reaches
for "SCD2" because "it changes over time" pattern-matches, without asking what kind of change.

## 8. One query to have ready

Top users by storage growth this week vs last week:

```sql
WITH this_week AS (
  SELECT user_id, MAX(total_bytes_used) AS bytes_now
  FROM fct_storage_snapshot WHERE snapshot_date >= current_date - 7
  GROUP BY user_id
), last_week AS (
  SELECT user_id, MAX(total_bytes_used) AS bytes_then
  FROM fct_storage_snapshot WHERE snapshot_date BETWEEN current_date - 14 AND current_date - 8
  GROUP BY user_id
)
SELECT t.user_id, t.bytes_now - l.bytes_then AS growth_bytes
FROM this_week t JOIN last_week l USING (user_id)
ORDER BY growth_bytes DESC LIMIT 20;
```
