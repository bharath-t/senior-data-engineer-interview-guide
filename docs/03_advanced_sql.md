# 03 — Advanced SQL: Senior/Lead Question Bank

**How to use this doc:** Load `00_setup_all.sql` (schema + seed in one file) in DBeaver against local Postgres. Open this doc side-by-side. For each pattern: read the prompt, write your own answer, then compare to the reference solution. Read the "Common mistake" section before you look at the answer.

---

## Table of Contents

1. [Keywords — Quick Reference](#1-keywords--quick-reference)
2. [How to Load the Data](#2-how-to-load-the-data)
3. [The 15 Patterns](#3-the-15-patterns)
   - P01 · De-dup with ROW_NUMBER
   - P02 · ROW_NUMBER vs RANK vs DENSE_RANK (ties)
   - P03 · Window frames: ROWS vs RANGE
   - P04 · LAG / LEAD + FIRST_VALUE / LAST_VALUE
   - P05 · Gaps-and-islands (consecutive streak)
   - P06 · Top-N per group
   - P07 · Anti-joins: NOT EXISTS vs LEFT JOIN IS NULL vs NOT IN
   - P08 · Inequality self-join (range overlap)
   - P09 · Conditional aggregation (CASE in SUM/COUNT; pivot)
   - P10 · CTEs + recursive CTEs (org chart)
   - P11 · Percentile / median (PERCENTILE_CONT vs DISC)
   - P12 · Date bucketing + gap-fill (generate_series)
   - P13 · Nth-highest salary (DENSE_RANK approach)
   - P14 · Cohort / retention analysis
   - P15 · Duplicate-row detection
4. [Query Optimization & MPP (Postgres vs Redshift)](#4-query-optimization--mpp-postgres-vs-redshift)
5. [SQL Breadth & Speed (Meta-style)](#5-sql-breadth--speed-meta-style)

---

## 1. Keywords — Quick Reference

| Term | One-line definition |
|---|---|
| `ROW_NUMBER()` | Unique sequential integer per row in a partition; no ties |
| `RANK()` | Same value → same rank; next rank skips (1,1,3) |
| `DENSE_RANK()` | Same value → same rank; next rank does NOT skip (1,1,2) |
| `PARTITION BY` | Resets window function calculation per group |
| `ORDER BY` in OVER | Defines sort order within the window |
| Window frame | `ROWS BETWEEN … AND …` or `RANGE BETWEEN … AND …` |
| `ROWS` mode | Physical row offset — predictable |
| `RANGE` mode | Logical value offset — includes all peers at boundary |
| `LAG(col, n)` | Value from n rows before current row in partition |
| `LEAD(col, n)` | Value from n rows after current row in partition |
| `FIRST_VALUE()` | First value in the window frame |
| `LAST_VALUE()` | Last value in the frame — default frame is NOT full partition! |
| Gaps-and-islands | Pattern to find consecutive date/value sequences |
| Anti-join | Find rows in A with no match in B |
| `NOT IN` NULL trap | If B contains a NULL, `NOT IN` returns empty because NULL ≠ anything |
| Inequality self-join | Join a table to itself on `<` or between — detects overlaps/pairs |
| Conditional aggregation | `SUM(CASE WHEN … THEN 1 ELSE 0 END)` — pivot-like without PIVOT |
| Recursive CTE | `WITH RECURSIVE` — walks a hierarchy or builds a date spine |
| `PERCENTILE_CONT` | Interpolated percentile (median is always a number) |
| `PERCENTILE_DISC` | Discrete percentile (picks an actual data value) |
| `generate_series` | Postgres built-in that emits a sequence of numbers or timestamps |
| Cohort | Group of users by their first-event month |
| Retention | % of a cohort still active N months later |

---

## 2. How to Load the Data

1. Open DBeaver. Connect to your local Postgres instance.
2. Open a new SQL script tab.
3. Run `hands_on/sql/00_setup_all.sql` — creates five tables, inserts test rows, and prints a row-count sanity check.
4. Verify: `SELECT count(*) FROM users;` → 12 rows.

Tables in scope: `users`, `orders`, `events`, `employees`, `logins`.

---

## 3. The 15 Patterns

---

### P01 · De-dup with ROW_NUMBER

**Prompt.**
The `events` table has duplicate rows — same `user_id`, `event_type`, `event_date`, and `session_id`. Write a query that returns one row per unique `(user_id, event_type, event_date, session_id)` combination, keeping the row with the lowest `id`.

**Technique tested.** `ROW_NUMBER() OVER (PARTITION BY … ORDER BY …)` as a de-dup filter inside a CTE.

**Common mistake.** Using `SELECT DISTINCT` — this works when every column is the key, but you lose the ability to choose *which* row to keep. Interviewers almost always want the row with the min/max of some column.

**Reference solution (Postgres).**

```sql
WITH ranked AS (
  SELECT *,
         ROW_NUMBER() OVER (
           PARTITION BY user_id, event_type, event_date, session_id
           ORDER BY id
         ) AS rn
  FROM events
)
SELECT id, user_id, event_type, event_date, session_id
FROM ranked
WHERE rn = 1;
```

Expected: rows (15, 16, 17) in the seed collapse to just row 15.

**Redshift divergence.** Same syntax. In Redshift you can also `DELETE USING` a CTE but `DELETE … WHERE id IN (SELECT …)` with `rn > 1` is the idiomatic cleanup.

---

### P02 · ROW_NUMBER vs RANK vs DENSE_RANK (ties)

**Prompt.**
In the `employees` table, within the `Engineering` department, rank employees by `salary` descending. Show all three ranking functions side-by-side for rows where salary = 85000 (IC Kavya and IC Rahul are tied).

**Technique tested.** Understanding the gap-skipping behavior of `RANK` vs the no-gap behavior of `DENSE_RANK`.

**Common mistake.** Using `RANK` when the interviewer wants "find the 3rd-highest salary" — if two people tie for 2nd, `RANK` skips to 4 and there is no rank-3 row. Use `DENSE_RANK` for Nth-highest problems.

**Reference solution (Postgres).**

```sql
SELECT
  name,
  salary,
  ROW_NUMBER()  OVER (PARTITION BY department ORDER BY salary DESC) AS rn,
  RANK()        OVER (PARTITION BY department ORDER BY salary DESC) AS rnk,
  DENSE_RANK()  OVER (PARTITION BY department ORDER BY salary DESC) AS dense_rnk
FROM employees
WHERE department = 'Engineering'
ORDER BY salary DESC;
```

Expected output (full `Engineering` department — note the VP and managers sit in this department too, so the IC tie lands at rank 4, not rank 1):

| name | salary | rn | rnk | dense_rnk |
|---|---|---|---|---|
| VP Ananya | 350000 | 1 | 1 | 1 |
| Mgr Tanvi | 200000 | 2 | 2 | 2 |
| Mgr Suresh | 195000 | 3 | 3 | 3 |
| IC Kavya | 85000 | 4 | 4 | 4 |
| IC Rahul | 85000 | 5 | 4 | 4 |
| IC Pooja | 82000 | 6 | 6 | 5 |
| IC Sanjay | 78000 | 7 | 7 | 6 |

Notice the tie at 85000: `ROW_NUMBER` still gives distinct 4 and 5. `RANK` gives 4 and 4, then **skips to 6** for the next row. `DENSE_RANK` gives 4 and 4, then **continues at 5** — no gap.

(Watch the trap: don't assume a department is only its ICs. If you'd filtered to ICs only, the tie would sit at rank 1 — a good thing to clarify with the interviewer before you write the query.)

**In interviews:** "Which function would you use for Nth-highest salary?" Answer: `DENSE_RANK`. Reason: ties don't eat up a rank position, so rank N always exists if at least N distinct salaries exist.

**Redshift divergence.** None — all three functions work identically.

---

### P03 · Window frames: ROWS vs RANGE

**Prompt.**
In the `orders` table, for each `user_id` compute a 3-row rolling sum of `amount` ordered by `ordered_at`. Then explain what changes if you switch from `ROWS` to `RANGE`.

**Technique tested.** Understanding that the default frame `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` is not the same as a physical 3-row window, and that `RANGE` can silently include more rows than expected when there are ties on the ORDER BY column.

**Common mistake.** Writing `ORDER BY ordered_at` without a frame clause and assuming it's a rolling 3-row window. Without an explicit `ROWS` frame, Postgres uses `RANGE UNBOUNDED PRECEDING TO CURRENT ROW` — running total, not rolling.

**Reference solution (Postgres).**

```sql
SELECT
  user_id,
  ordered_at::date              AS order_date,
  amount,
  -- explicit rolling 3-row window
  SUM(amount) OVER (
    PARTITION BY user_id
    ORDER BY ordered_at
    ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
  ) AS rolling_3row_sum,
  -- default (running total — NOT rolling)
  SUM(amount) OVER (
    PARTITION BY user_id
    ORDER BY ordered_at
  ) AS running_total
FROM orders
WHERE status = 'completed'
ORDER BY user_id, ordered_at;
```

**ROWS vs RANGE — the key rule:**

| Mode | Meaning of frame boundary |
|---|---|
| `ROWS BETWEEN 2 PRECEDING AND CURRENT ROW` | Exactly the 2 physical rows before + current row |
| `RANGE BETWEEN 2 PRECEDING AND CURRENT ROW` | All rows whose ORDER BY value is within 2 units of current row's value |

`RANGE` makes sense for numeric/date windows: `RANGE BETWEEN INTERVAL '7 days' PRECEDING AND CURRENT ROW` gives a sliding 7-day window. For a strict row-count window, always use `ROWS`.

**In interviews:** "What is the default window frame when you write `ORDER BY` but no frame clause?" Answer: `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` — i.e., a running total. This surprises many people.

**Redshift divergence.** Redshift supports `ROWS` mode and basic `RANGE UNBOUNDED`/`CURRENT ROW` but does NOT support `RANGE` with a numeric or interval offset (e.g., `RANGE BETWEEN INTERVAL '7 days' PRECEDING AND CURRENT ROW` fails). Use `ROWS` for rolling windows on Redshift.

---

### P04 · LAG / LEAD + FIRST_VALUE / LAST_VALUE

**Prompt.**
For user 1's `orders` (sorted by `ordered_at`), show: the previous order amount (`LAG`), the next order amount (`LEAD`), the first-ever order amount (`FIRST_VALUE`), and the last-ever order amount (`LAST_VALUE`).

**Technique tested.** `LAST_VALUE` requires an explicit full frame — without it, the default frame stops at the current row.

**Common mistake.** Writing `LAST_VALUE(amount) OVER (PARTITION BY user_id ORDER BY ordered_at)` and getting the *current* row's value for every row (because the default frame ends at current row, so "last" = current).

**Reference solution (Postgres).**

```sql
SELECT
  id,
  ordered_at::date                       AS order_date,
  amount,
  LAG(amount,  1) OVER w                AS prev_amount,
  LEAD(amount, 1) OVER w                AS next_amount,
  FIRST_VALUE(amount) OVER w            AS first_amount,
  -- WRONG default:
  LAST_VALUE(amount)  OVER w            AS last_value_wrong,
  -- CORRECT — extend frame to partition end:
  LAST_VALUE(amount)  OVER (
    PARTITION BY user_id
    ORDER BY ordered_at
    ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
  )                                      AS last_value_correct
FROM orders
WHERE user_id = 1
  AND status  = 'completed'
WINDOW w AS (PARTITION BY user_id ORDER BY ordered_at)
ORDER BY ordered_at;
```

The `WINDOW w AS (…)` clause (named window) avoids repeating the `OVER` definition — valid in Postgres and useful in interviews to show you know the shorthand.

**In interviews:** When asked about `LAST_VALUE`, always mention the frame gotcha. It's a classic gotcha question.

**Redshift divergence.** Named `WINDOW` clause (`WINDOW w AS (…)`) is NOT supported on Redshift. You must repeat the full `OVER (…)` each time.

---

### P05 · Gaps-and-islands: finding consecutive streaks

**Prompt.**
Using the `logins` table, find each user's login streaks. A streak is a group of consecutive calendar days with at least one login. Output: `user_id`, `streak_start`, `streak_end`, `streak_length_days`.

**Technique tested.** The classic `date − ROW_NUMBER()` island-grouping trick. Rows in the same island produce the same `(date - rn)` value.

**Common mistake.** Forgetting to de-duplicate logins first (a user may log in multiple times a day). If you don't collapse to one row per day, the row-number trick gives wrong groups.

**Reference solution (Postgres).**

```sql
WITH daily AS (
  -- de-dup: one row per (user_id, calendar day)
  SELECT
    user_id,
    login_at::date AS login_day
  FROM logins
  GROUP BY user_id, login_at::date
),
grouped AS (
  SELECT
    user_id,
    login_day,
    -- island key: same value → same streak
    login_day - ROW_NUMBER() OVER (
      PARTITION BY user_id ORDER BY login_day
    )::int * INTERVAL '1 day' AS island_key
  FROM daily
)
SELECT
  user_id,
  MIN(login_day)                     AS streak_start,
  MAX(login_day)                     AS streak_end,
  COUNT(*)                           AS streak_length_days
FROM grouped
GROUP BY user_id, island_key
ORDER BY user_id, streak_start;
```

Expected for user 1: streak Jan 2–6 (5 days), then streak Jan 8 (1 day).
Expected for user 4: streak Feb 10–14 (5 days).

**Why the trick works.** Within a streak, each consecutive date increments by 1 day and so does ROW_NUMBER. Their difference stays constant. A gap breaks the sequence, shifting the difference to a new constant.

**In interviews:** Walk through the `daily` CTE first. Interviewers want to see you handle the multi-login-per-day case before showing the island trick.

**Redshift divergence.** Works the same. `login_at::date` is valid Redshift syntax. `DATE_TRUNC('day', login_at)` is the more explicit form if asked.

---

### P06 · Top-N per group

**Prompt.**
Find the top 2 orders by `amount` per `user_id` (status = 'completed' only). If there are fewer than 2 completed orders for a user, return however many exist.

**Technique tested.** `ROW_NUMBER() OVER (PARTITION BY … ORDER BY … DESC)` filter. Knowing when to use `ROW_NUMBER` (strict top-N) vs `RANK`/`DENSE_RANK` (top-N including ties).

**Common mistake.** Using a correlated subquery with `LIMIT` — this works but is slower and less readable. The window-function CTE is the standard senior answer.

**Reference solution (Postgres).**

```sql
WITH ranked AS (
  SELECT
    user_id,
    id            AS order_id,
    amount,
    ordered_at,
    ROW_NUMBER() OVER (
      PARTITION BY user_id
      ORDER BY amount DESC, id ASC    -- id as tiebreaker
    ) AS rn
  FROM orders
  WHERE status = 'completed'
)
SELECT user_id, order_id, amount, ordered_at
FROM ranked
WHERE rn <= 2
ORDER BY user_id, rn;
```

**Variant.** If the question says "top 2 including ties" (e.g., if two orders share the 2nd-highest amount, return both), replace `ROW_NUMBER` with `DENSE_RANK` and filter `WHERE dense_rn <= 2`.

**Redshift divergence.** None.

---

### P07 · Anti-joins: NOT EXISTS vs LEFT JOIN IS NULL vs NOT IN

**Prompt.**
Find users who have NEVER placed a `completed` order. Three ways: `NOT EXISTS`, `LEFT JOIN … IS NULL`, and `NOT IN`. Explain which one is safe when the subquery can return NULLs.

**Technique tested.** Three-valued logic: in SQL, `NULL = NULL` is `UNKNOWN`, not TRUE. `NOT IN (…, NULL)` evaluates to UNKNOWN for every row, returning zero rows — the classic silent trap.

**Common mistake.** Using `NOT IN` without realising the subquery could contain NULLs. In the seed, `events.user_id` can be NULL — making `NOT IN (SELECT user_id FROM events)` return 0 rows silently.

**Reference solution (Postgres).**

```sql
-- Method 1: NOT EXISTS (always safe)
SELECT u.id, u.name
FROM users u
WHERE NOT EXISTS (
  SELECT 1
  FROM orders o
  WHERE o.user_id = u.id
    AND o.status = 'completed'
);

-- Method 2: LEFT JOIN … IS NULL (safe, often same plan as NOT EXISTS)
SELECT u.id, u.name
FROM users u
LEFT JOIN orders o
  ON o.user_id = u.id AND o.status = 'completed'
WHERE o.id IS NULL;

-- Method 3: NOT IN (UNSAFE if subquery has NULLs — demo the trap)
-- This works here because users.id is NOT NULL in the subquery source:
SELECT id, name
FROM users
WHERE id NOT IN (
  SELECT user_id FROM orders WHERE status = 'completed'
);

-- The NULL trap: run this and notice it returns ZERO rows even though
-- we know anonymous events exist with NULL user_id:
SELECT id, name
FROM users
WHERE id NOT IN (
  SELECT user_id FROM events   -- contains NULLs!
);
-- Fix: filter NULLs out of the subquery
SELECT id, name
FROM users
WHERE id NOT IN (
  SELECT user_id FROM events WHERE user_id IS NOT NULL
);
```

Expected: users 10 (Lata) and 12 (Ghost) have no completed orders.

**In interviews:** State upfront: "I default to `NOT EXISTS` for anti-joins because it's NULL-safe. `NOT IN` is a footgun when the subquery touches a nullable column."

**Redshift divergence.** None — same three-valued logic applies.

---

### P08 · Inequality self-join (range overlap)

**Prompt.**
Using the `logins` table, find all pairs of *different* users who logged in within 30 minutes of each other on the same calendar day. Return `(user1_id, user2_id, login1_at, login2_at, minutes_apart)`. Avoid returning both (A,B) and (B,A).

**Technique tested.** Self-join on the same table with a range predicate (`l2.login_at BETWEEN l1.login_at AND l1.login_at + INTERVAL '30 minutes'`) plus `l1.user_id < l2.user_id` to avoid duplicates.

**Common mistake.** Forgetting the `l1.user_id < l2.user_id` guard — returns every pair twice. Or using `l1.id != l2.id` without any ordering constraint, which still returns (A,B) and (B,A).

**Reference solution (Postgres).**

```sql
SELECT
  l1.user_id                                          AS user1_id,
  l2.user_id                                          AS user2_id,
  l1.login_at                                         AS login1_at,
  l2.login_at                                         AS login2_at,
  EXTRACT(EPOCH FROM (l2.login_at - l1.login_at)) / 60
    AS minutes_apart
FROM logins l1
JOIN logins l2
  ON  l1.user_id < l2.user_id                 -- avoid (A,B)+(B,A)
  AND l1.login_at::date = l2.login_at::date   -- same calendar day
  AND l2.login_at BETWEEN l1.login_at
                      AND l1.login_at + INTERVAL '30 minutes'
ORDER BY l1.login_at;
```

Expected: on 2024-04-01, user 1 logged in at 09:00, user 2 at 09:20 (20 min), user 2 and user 3 at 09:20 & 09:45 (25 min). User 4 at 11:00 is >1h away — excluded.

**Redshift divergence.** `EXTRACT(EPOCH FROM …)` works on Redshift. `DATEDIFF('minute', l1.login_at, l2.login_at)` is more idiomatic there.

---

### P09 · Conditional aggregation (CASE in SUM/COUNT; pivot)

**Prompt.**
From the `orders` table, produce a monthly summary (Jan–May 2024) where each row is a month, with columns: `month`, `completed_revenue`, `cancelled_count`, `returned_count`, `total_orders`.

**Technique tested.** `SUM(CASE WHEN status = 'X' THEN amount ELSE 0 END)` and `COUNT(CASE WHEN … THEN 1 END)` — the portable cross-DB pivot.

**Common mistake.** Using `FILTER (WHERE …)` syntax (Postgres extension) without noting it doesn't work on Redshift. Also: using `COUNT(CASE WHEN … THEN 1 ELSE 0 END)` — this counts zero rows too because 0 is not NULL. Use `COUNT(CASE WHEN … THEN 1 END)` — NULL is ignored by COUNT.

**Reference solution (Postgres).**

```sql
SELECT
  DATE_TRUNC('month', ordered_at)::date          AS month,
  SUM(CASE WHEN status = 'completed'
           THEN amount ELSE 0 END)               AS completed_revenue,
  COUNT(CASE WHEN status = 'cancelled'
             THEN 1 END)                         AS cancelled_count,
  COUNT(CASE WHEN status = 'returned'
             THEN 1 END)                         AS returned_count,
  COUNT(*)                                       AS total_orders
FROM orders
GROUP BY DATE_TRUNC('month', ordered_at)
ORDER BY month;
```

**Postgres-only variant using FILTER:**

```sql
-- Cleaner syntax, NOT available on Redshift
SUM(amount) FILTER (WHERE status = 'completed') AS completed_revenue,
COUNT(*)    FILTER (WHERE status = 'cancelled') AS cancelled_count
```

**In interviews:** Mention both syntaxes. Use `CASE` in production Redshift code; use `FILTER` if you're on Postgres.

**Redshift divergence.** `FILTER (WHERE …)` is not supported. Stick with `CASE`.

---

### P10 · CTEs + recursive CTEs (org chart)

**Prompt (two parts).**
- 10a: Write a recursive CTE to return the entire reporting chain under `VP Ananya` (id = 2), showing each employee's `level` (depth from the root of the subtree) and their `manager_name`.
- 10b: Build a date spine for 2024-01-01 to 2024-01-07 using a recursive CTE (useful when `generate_series` is not available, e.g. Redshift).

**Technique tested.** `WITH RECURSIVE`, `UNION ALL` (not `UNION`), anchor + recursive member, cycle guard.

**Common mistake.** Using `UNION` instead of `UNION ALL` — `UNION` deduplicates, which drops real rows in a hierarchy. Also: forgetting a `WHERE` or max-depth guard for circular refs (manager_id pointing back up).

**Reference solution — P10a (Postgres).**

```sql
WITH RECURSIVE org_tree AS (
  -- anchor: start at VP Ananya
  SELECT
    id,
    name,
    manager_id,
    0            AS lvl,
    name         AS manager_name
  FROM employees
  WHERE id = 2

  UNION ALL

  -- recursive: find direct reports
  SELECT
    e.id,
    e.name,
    e.manager_id,
    ot.lvl + 1,
    ot.name          AS manager_name
  FROM employees e
  JOIN org_tree ot ON e.manager_id = ot.id
)
SELECT id, name, manager_name, lvl AS depth
FROM org_tree
ORDER BY lvl, id;
```

Expected: Ananya (level 0) → Mgr Tanvi, Mgr Suresh (level 1) → IC Kavya, IC Rahul, IC Sanjay, IC Pooja (level 2).

**Production-hardened variant — cycle guard + LEFT JOIN.** On data you don't fully trust, a `manager_id` that points back up the tree creates a cycle, and `UNION ALL` will loop forever until the query crashes. Guard it. Also use `LEFT JOIN` for the manager lookup so a root with `manager_id IS NULL` isn't silently dropped.

```sql
WITH RECURSIVE cte AS (
  SELECT id, name, manager_id, 0 AS level, ARRAY[id] AS path
  FROM employees
  WHERE id = 2

  UNION ALL

  SELECT emp.id, emp.name, emp.manager_id, cte.level + 1, cte.path || emp.id
  FROM employees emp
  JOIN cte ON cte.id = emp.manager_id
  WHERE NOT emp.id = ANY(cte.path)          -- cycle guard: don't revisit a node
)
SELECT c.id, c.name AS emp_name, e.name AS manager_name, c.level
FROM cte c
LEFT JOIN employees e ON c.manager_id = e.id  -- keeps root even if manager_id IS NULL
ORDER BY c.level, c.id;
```

**Three ways to guard a recursive CTE against cycles:**

| Guard | How | Output | Portable | Notes |
|---|---|---|---|---|
| Depth cap | `WHERE cte.level < N` in recursive member | still emits the loop, just truncated | ✅ any DB | crude; pick `N` above max real depth |
| Path array | carry `ARRAY[id]`, filter `WHERE NOT emp.id = ANY(cte.path)` | clean; cuts loop where it closes | ✅ any DB | best default; `path` also gives lineage |
| `CYCLE` clause | append `) CYCLE id SET is_cycle USING path`, then `WHERE NOT is_cycle` | clean; flags the closing row | ❌ Postgres 14+ only | least code |

Default to the **path-array** guard (portable, self-documenting); mention the `CYCLE` clause as the PG14+ shorthand. A bare depth cap works in a pinch but still produces the repeated rows.

**Reference solution — P10b (date spine without generate_series).**

```sql
WITH RECURSIVE date_spine AS (
  SELECT '2024-01-01'::date AS dt

  UNION ALL

  SELECT dt + 1
  FROM date_spine
  WHERE dt < '2024-01-07'
)
SELECT dt FROM date_spine;
```

**In interviews:** For org-chart questions, mention: (1) `UNION ALL` not `UNION`, (2) add a cycle guard if data quality is uncertain (`WHERE lvl < 10` or Postgres's native `CYCLE` clause in PG 14+).

**Redshift divergence.** Recursive CTEs work on Redshift. `generate_series` is NOT available on Redshift for dates — the recursive date-spine approach (P10b) is the Redshift workaround.

---

### P11 · Percentiles and median

**Prompt.**
For each `department` in `employees`, compute: the median salary, the 25th percentile salary, the 75th percentile salary, using both `PERCENTILE_CONT` and `PERCENTILE_DISC`.

**Technique tested.** Ordered-set aggregate syntax: `PERCENTILE_CONT(fraction) WITHIN GROUP (ORDER BY col)`. Understanding the difference between continuous (interpolated) and discrete (actual data value) variants.

**Common mistake.** Confusing `PERCENTILE_CONT` and `PERCENTILE_DISC`. With two values at the 50th percentile, `PERCENTILE_CONT(0.5)` returns their average (may not be a real salary), while `PERCENTILE_DISC(0.5)` returns the lower actual value.

**Reference solution (Postgres).**

```sql
SELECT
  department,
  COUNT(*)                                             AS headcount,
  ROUND(AVG(salary), 2)                               AS avg_salary,
  PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY salary) AS median_cont,
  PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY salary) AS median_disc,
  PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY salary) AS p25,
  PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY salary) AS p75
FROM employees
GROUP BY department
ORDER BY department;
```

**Redshift divergence.** Redshift supports `PERCENTILE_CONT` and `MEDIAN` as window functions only (with `OVER`), not as aggregate functions with `WITHIN GROUP`. The syntax is:

```sql
-- Redshift syntax (window function form):
SELECT department, salary,
  MEDIAN(salary) OVER (PARTITION BY department) AS median_salary
FROM employees;
```

Postgres also supports the window form. For aggregated (single-row-per-group) output on Redshift, use a subquery + window function approach.

---

### P12 · Date bucketing + gap-fill with generate_series

**Prompt.**
For user 1, generate a daily count of events for every day from `2024-01-02` to `2024-01-13`. Days with no events should appear as 0 (not missing).

**Technique tested.** `generate_series` to build a spine of all dates, then `LEFT JOIN` to the actual data, then `COALESCE(count, 0)` to fill gaps.

**Common mistake.** Using an `INNER JOIN` instead of `LEFT JOIN` — missing days simply disappear. Also: forgetting that `generate_series` produces a row per date but counting the join result with `COUNT(*)` counts the spine row even when no event exists.

**Reference solution (Postgres).**

```sql
WITH date_spine AS (
  SELECT generate_series(
    '2024-01-02'::date,
    '2024-01-13'::date,
    INTERVAL '1 day'
  )::date AS day
),
daily_events AS (
  SELECT
    event_date,
    COUNT(*) AS event_count
  FROM events
  WHERE user_id = 1
  GROUP BY event_date
)
SELECT
  ds.day,
  COALESCE(de.event_count, 0) AS event_count
FROM date_spine ds
LEFT JOIN daily_events de ON de.event_date = ds.day
ORDER BY ds.day;
```

Expected: days 2024-01-07 and 2024-01-08 show `event_count = 0` because of the seed gap.

**Redshift divergence.** `generate_series` is NOT available on Redshift. Use a recursive CTE date spine (see P10b) or a pre-built calendar table. This is a common Redshift gotcha.

---

### P13 · Nth-highest salary

**Prompt.**
Find the 3rd-highest distinct salary across all employees. Handle ties correctly (if two people share the 2nd-highest salary, the 3rd-highest is still a different distinct value, not the 4th row by ordering).

**Technique tested.** Difference between "3rd-highest distinct salary" vs "3rd row ordered by salary" — they differ when there are ties. `DENSE_RANK` on distinct values is the safe approach.

**Common mistake.** Using `ORDER BY salary DESC LIMIT 1 OFFSET 2` — this gives the 3rd *row*, not the 3rd *distinct* salary. With ties, you get the wrong answer.

**Reference solution (Postgres).**

```sql
-- Method 1: DENSE_RANK on distinct salaries (clearest)
WITH ranked AS (
  SELECT DISTINCT
    salary,
    DENSE_RANK() OVER (ORDER BY salary DESC) AS rnk
  FROM employees
)
SELECT salary
FROM ranked
WHERE rnk = 3;

-- Method 2: Subquery approach (works anywhere including older DBs)
SELECT MIN(salary) AS third_highest
FROM (
  SELECT DISTINCT salary
  FROM employees
  ORDER BY salary DESC
  LIMIT 3
) t;
```

Expected: the three highest distinct salaries are 500000 (CEO), 350000 (VP Ananya), 330000 (VP Girish) → 3rd = 330000.

**In interviews:** State: "I'll use `DENSE_RANK` because it handles ties correctly. `LIMIT/OFFSET` gives the wrong answer when salaries are tied."

**Redshift divergence.** Both methods work on Redshift.

---

### P14 · Cohort / retention analysis

**Prompt.**
Define a user's cohort as the month of their first event in the `events` table. Compute a monthly retention table: for each cohort (Jan / Feb / Mar 2024), what fraction of users made a purchase in each subsequent month (months 0, 1, 2)?

**Technique tested.** Anchor to the first event per user, then compute month offset, then count distinct users per `(cohort_month, offset)` divided by cohort size.

**Common mistake.** Counting orders instead of distinct users — a user who buys twice in month 1 should count as 1. Use `COUNT(DISTINCT user_id)`. Also: including cancelled/returned events in the "retained" definition.

**Reference solution (Postgres).**

```sql
WITH first_event AS (
  -- cohort = month of user's first event (any type)
  SELECT
    user_id,
    DATE_TRUNC('month', MIN(event_date))::date AS cohort_month
  FROM events
  WHERE user_id IS NOT NULL
  GROUP BY user_id
),
cohort_sizes AS (
  SELECT cohort_month, COUNT(DISTINCT user_id) AS cohort_size
  FROM first_event
  GROUP BY cohort_month
),
purchases AS (
  SELECT
    e.user_id,
    fe.cohort_month,
    DATE_TRUNC('month', e.event_date)::date     AS activity_month,
    -- months offset since cohort start
    EXTRACT(YEAR  FROM AGE(
      DATE_TRUNC('month', e.event_date),
      fe.cohort_month
    )) * 12 +
    EXTRACT(MONTH FROM AGE(
      DATE_TRUNC('month', e.event_date),
      fe.cohort_month
    ))                                           AS month_offset
  FROM events e
  JOIN first_event fe ON fe.user_id = e.user_id
  WHERE e.event_type = 'purchase'
    AND e.user_id IS NOT NULL
)
SELECT
  p.cohort_month,
  cs.cohort_size,
  p.month_offset,
  COUNT(DISTINCT p.user_id)                      AS retained_users,
  ROUND(
    COUNT(DISTINCT p.user_id)::numeric / cs.cohort_size,
    2
  )                                              AS retention_rate
FROM purchases p
JOIN cohort_sizes cs ON cs.cohort_month = p.cohort_month
GROUP BY p.cohort_month, cs.cohort_size, p.month_offset
ORDER BY p.cohort_month, p.month_offset;
```

Expected (from seed):

| cohort_month | cohort_size | month_offset | retained_users | retention_rate |
|---|---|---|---|---|
| 2024-01-01 | 3 | 0 | 2 | 0.67 |
| 2024-01-01 | 3 | 1 | 1 | 0.33 |
| 2024-01-01 | 3 | 2 | 1 | 0.33 |
| 2024-02-01 | 3 | 0 | 1 | 0.33 |
| 2024-02-01 | 3 | 1 | 1 | 0.33 |
| 2024-03-01 | 2 | 0 | 2 | 1.00 |
| 2024-04-01 | 1 | 0 | 1 | 1.00 |

Reading the Jan-2024 cohort (users 1, 2, 7 — 3 users): at offset 0 (Jan), users **1 and 2** both purchased → 2/3 = **67%**. At offset 1 (Feb), only user **7** purchased → 1/3 = **33%**. At offset 2 (Mar), user **7** again → **33%**. Note that retention here is non-monotonic across offsets because each user only shows up in the months they actually purchased — a real cohort table would typically define retention as "active in month N *or later*," which is a good nuance to raise with the interviewer.

**In interviews:** Draw the cohort grid on a whiteboard first — rows = cohort months, columns = offset. This makes the GROUP BY structure obvious. Then write the CTE.

**Redshift divergence.** `DATE_TRUNC` and `AGE` work on Redshift. `DATEDIFF('month', cohort_month, activity_month)` is the idiomatic Redshift way to compute month offset — cleaner than the `EXTRACT(YEAR … * 12 + MONTH …)` approach.

---

### P15 · Duplicate-row detection

**Prompt.**
Without deleting anything, find all rows in the `events` table that are "true duplicates" — meaning another row exists with the same `user_id`, `event_type`, `event_date`, and `session_id`. Return the duplicate rows (not just the ones to keep).

**Technique tested.** Two approaches: `GROUP BY … HAVING COUNT(*) > 1` joined back to the table, or `COUNT(*) OVER (PARTITION BY all_cols)` window function.

**Common mistake.** Using `GROUP BY … HAVING COUNT(*) > 1` and reporting only the aggregate — this gives you the key values but not the individual row IDs. The window approach gives you the actual rows including their `id`.

**Reference solution (Postgres).**

```sql
-- Method 1: Window function (returns every duplicate row, including IDs)
SELECT *
FROM (
  SELECT *,
         COUNT(*) OVER (
           PARTITION BY user_id, event_type, event_date, session_id
         ) AS dup_count
  FROM events
) t
WHERE dup_count > 1
ORDER BY user_id, event_type, event_date, session_id, id;

-- Method 2: GROUP BY + HAVING (returns the key + count only)
SELECT
  user_id,
  event_type,
  event_date,
  session_id,
  COUNT(*) AS occurrences
FROM events
GROUP BY user_id, event_type, event_date, session_id
HAVING COUNT(*) > 1;
```

Expected: rows 15, 16, 17 (user 3, `add_to_cart`, 2024-02-05, sess-c1) all appear in Method 1 output with `dup_count = 3`.

**To get the IDs to delete (keep lowest, delete rest):**

```sql
DELETE FROM events
WHERE id IN (
  SELECT id
  FROM (
    SELECT id,
           ROW_NUMBER() OVER (
             PARTITION BY user_id, event_type, event_date, session_id
             ORDER BY id
           ) AS rn
    FROM events
  ) t
  WHERE rn > 1
);
```

**In interviews:** Lead with Method 1 (window) — it's more powerful because you see the full rows. Then mention the `DELETE` pattern to clean them up. Pairs naturally with P01.

**Redshift divergence.** Both methods work. For large tables on Redshift, consider `CREATE TABLE … AS SELECT … WHERE rn = 1` then drop and rename — faster than `DELETE` on Redshift (column-store, no row-level deletions under the hood).

---

## Quick Cross-Reference: Patterns by Table

| Table | Patterns that use it |
|---|---|
| `employees` | P02, P10a, P11, P13 |
| `orders` | P03, P06, P09, P14 (via events anchor) |
| `events` | P01, P05 (via logins also), P07, P12, P14, P15 |
| `logins` | P05, P08 |
| `users` | P07 (anti-join target) |

## Quick Cross-Reference: Redshift Divergences

| Pattern | Postgres | Redshift difference |
|---|---|---|
| P03 (window frames) | `RANGE BETWEEN INTERVAL …` | Not supported — use `ROWS` |
| P04 (named window) | `WINDOW w AS (…)` | Not supported |
| P09 (FILTER) | `FILTER (WHERE …)` | Not supported — use `CASE` |
| P10b / P12 (generate_series) | `generate_series(date, date, '1 day')` | Not available — use recursive CTE |
| P11 (percentile) | `PERCENTILE_CONT … WITHIN GROUP` | Window function form only; `MEDIAN()` window |
| P14 (month offset) | `EXTRACT(YEAR FROM AGE(…)) * 12 + …` | Use `DATEDIFF('month', …, …)` |

---

## 4. Query Optimization & MPP (Postgres vs Redshift)

The **SQL & query-optimization round** isn't only "write the query" — it's "this query runs 40 minutes, diagnose and fix it," and "why is this fast on Postgres but slow on Redshift?" That's testing whether you understand **row-store OLTP vs columnar MPP**. This is the senior separator.

### 4.1 Reading an EXPLAIN plan

`EXPLAIN` shows the planner's intended plan; `EXPLAIN ANALYZE` actually runs it and shows real timings and row counts. Read it **bottom-up, inside-out** (leaf nodes execute first).

```sql
EXPLAIN ANALYZE
SELECT c.category, SUM(o.amount)
FROM orders o JOIN products p ON p.product_id = o.product_id
JOIN categories c ON c.category_id = p.category_id
WHERE o.ordered_at >= now() - interval '30 days'
GROUP BY c.category;
```

What to look for, in order of how often it's the culprit:

| Signal in the plan | Meaning | Fix |
|---|---|---|
| **Seq Scan** on a big table with a selective filter | No usable index → full scan | Add an index on the filter column; check the predicate is sargable |
| **Estimated rows ≫ / ≪ actual rows** | Stale statistics → bad plan | `ANALYZE` the table; planner picks wrong join order without good stats |
| **Nested Loop** over large inputs | Row-by-row join on big sets | Want **Hash Join** (equality, large unsorted) or **Merge Join** (pre-sorted) instead |
| **Sort** / **Hash** spilling to disk (`external merge Disk`) | Not enough `work_mem` | Raise `work_mem`, or reduce rows before the sort |
| High **cost** node far from root | The expensive step | Target that node specifically |

**Sargable predicates** (Search-ARGument-able): a predicate that can use an index. `WHERE created_at >= '2024-01-01'` is sargable; `WHERE date(created_at) = '2024-01-01'` or `WHERE col + 0 = 5` or a leading-wildcard `LIKE '%foo'` are **not** — wrapping the column in a function kills the index. Rewrite to leave the column bare.

### 4.2 The "40-minute query" diagnostic checklist

Walk it out loud in this order:

1. **Get the plan** — `EXPLAIN ANALYZE`. Don't guess; read where time actually goes.
2. **Statistics fresh?** — `ANALYZE`. A stale row-count estimate is the most common cause of a catastrophic plan.
3. **Scans** — any Seq Scan that should be an index scan? Is the filter sargable? Is there a useful **composite index** in the right column order (filter cols before range cols)?
4. **Joins** — join order sensible? Nested loop on big tables → push toward hash/merge; ensure join keys are indexed and same type (an `int`↔`bigint` or `text`↔`varchar` mismatch forces a cast and blocks index use).
5. **Spills** — sorts/hashes going to disk → raise `work_mem` or cut rows earlier (filter/aggregate before the join).
6. **Volume** — are you scanning more than you need? Add a **partition-pruning** filter; push predicates down before joins/aggregations (**predicate pushdown**); select only needed columns (matters hugely on columnar).
7. **Skew** (MPP) — see 4.4.

### 4.3 Why fast on Postgres, slow on Redshift (or vice versa) — OLTP vs MPP

This is the conceptual question. The answer is **row-store single-node OLTP vs columnar shared-nothing MPP**.

| | Postgres (OLTP, row store) | Redshift / Snowflake / BigQuery (MPP, columnar) |
|---|---|---|
| Storage | **Row-oriented** — whole row together | **Columnar** — each column stored/compressed separately |
| Sweet spot | Point lookups, OLTP writes, single-row reads, indexed selective queries | Big scans/aggregations over few columns across billions of rows |
| Indexes | B-tree indexes are central | **No traditional indexes** — relies on column pruning, zone maps, dist/sort keys |
| Parallelism | Single node (mostly) | **Shared-nothing** — data sharded across nodes/slices, query runs in parallel |
| `SELECT *` | Cheap-ish | **Expensive** — columnar pays per column; select only what you need |

**Concrete "why the difference":**
- A **point lookup by id** (`WHERE user_id = 42`) is instant on Postgres (B-tree) but can be a poor fit on Redshift, which has no such index and may scan a slice — Postgres wins.
- A **full-table aggregation** over 2 columns across 5 B rows is brutal on single-node Postgres but is exactly what columnar MPP is built for — Redshift wins.
- A query that was tuned with a Postgres index can be slow on Redshift if the **dist/sort keys are wrong** (next section), because there's no index to save it.

### 4.4 Redshift-specific knobs: distribution & sort keys, skew

Redshift has no indexes — performance comes from **how data is distributed across nodes** and **how it's sorted within a node**.

**Distribution style (`DISTSTYLE`)** — controls which node/slice a row lands on:
- **KEY** — distribute by a column's hash. Set the **join key** as the dist key on both tables so matching rows are **co-located** → join happens locally, no network shuffle. The big lever for join performance.
- **ALL** — full copy of the table on every node. Use for **small dimension tables** so any fact can join locally.
- **EVEN** — round-robin. Default when there's no obvious join/group key.
- **AUTO** — Redshift decides (modern default).

**Sort key (`SORTKEY`)** — physical row order within a slice; enables **zone maps** to skip blocks (the columnar analog of partition pruning). Put your **most common range/filter column** (usually a date) as the sort key → range scans skip most blocks.

**Distribution skew** — if the dist key is **low-cardinality or lopsided** (e.g., distribute by `country` where 80% of rows are one country), one slice gets most of the data and the whole parallel query waits on it. Diagnose with `SVV_TABLE_INFO` (skew ratio). **Fix:** pick a higher-cardinality, evenly-distributed dist key (or EVEN). This is the MPP analog of Spark data skew.

> **Senior one-liner:** *"On an MPP warehouse there are no indexes — I'd set the dist key to the join key so the join is co-located, ALL-distribute the small dims, sort-key on the date filter for zone-map pruning, and check `SVV_TABLE_INFO` for distribution skew. Predicate pushdown + selecting only the needed columns matters far more on columnar than on a row store."*

### 4.5 Skew, predicate pushdown, partition pruning — the portable concepts

- **Predicate pushdown** — apply `WHERE` filters as early/low as possible (at the scan, before joins/aggregations) so less data flows up. On Parquet/lakehouse, pushdown into the file reader skips row groups; see [07](07_spark_internals.md), [11](11_lakehouse_table_formats.md).
- **Partition pruning** — a filter on the partition column lets the engine skip whole partitions/files (scan 1 day, not 2 years). Requires the query to filter on the partition column with a sargable predicate.
- **Skew** — uneven key distribution overloads one worker/slice. Shows up in Spark (one long task), Redshift (one hot slice), and group-bys on a lopsided key. Mitigations: better key, salting, broadcast small side.

---

## 5. SQL Breadth & Speed (Meta-style)

Some loops — **Meta** most notably — test SQL by **volume and breadth**, not trick difficulty: ~10 questions in an hour, and they keep going past where other companies stop. Two implications for prep:

1. **Know the *full* window-function family**, not just `ROW_NUMBER`/`RANK`. Be able to reach for the right one instantly:

| Function | Use it for |
|---|---|
| `DENSE_RANK` | ranking with no gaps after ties (Nth-highest) |
| `NTILE(n)` | bucketing into n groups — quartiles/deciles/percentile bands |
| `PERCENT_RANK` / `CUME_DIST` | relative standing / cumulative distribution |
| `LAG` / `LEAD` | period-over-period, gaps, sessionization |
| `FIRST_VALUE` / `LAST_VALUE` / `NTH_VALUE` | first/last/nth in a window (mind the frame!) |
| `SUM/AVG/COUNT … OVER (… ROWS/RANGE …)` | running totals, moving averages — **state the frame explicitly** |

2. **Drill for speed.** Re-do the §3 patterns **timed (~5 min each)** until they're automatic. At Meta the bar is *fast + correct across many*, not one hard query — **funnels, cohort/retention, sessionization, and segment breakdowns should be muscle memory**. Pull more reps from [05 Python DSA bank](05_python_dsa_questions.md) (the SQL-flavored ones) and re-run the §3 set cold.
