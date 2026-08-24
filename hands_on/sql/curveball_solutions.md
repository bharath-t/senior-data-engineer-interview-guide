# SQL Curveball Drills — Solutions Log

Practice problems that go *beyond* the 15 standard patterns in `docs/03_advanced_sql.md`.
Data: load `00_setup_all.sql` into local Postgres.

Format: each curveball shows **my attempt(s)**, the **refined/correct version**, and the **lesson**.

---

## Curveball 1 — Funnel conversion with ordering

**Q.** 3-step funnel `page_view → add_to_cart → purchase`. A user only counts at a
later stage if they did it **on or after** the date of the previous stage. Output one row:
`users_viewed, users_carted, users_purchased, view_to_cart_pct, cart_to_purchase_pct`.
Exclude anonymous (`user_id IS NULL`).

**Answer:** `9, 2, 2, 22, 100` — only users 1 and 6 carted-then-purchased in order.

### My solution A — chained inequality self-joins (WORKS)
```sql
select *, users_carted*100/users_viewed view_to_cart_pct, users_purchased*100/users_carted cart_to_purchase_pct from (
select count(1) users_viewed, sum(case when ac_date is not null then 1 else 0 end) users_carted,
sum(case when p_date is not null then 1 else 0 end) users_purchased
from (
select user_id, max(pv_date) pv_date, max(ac_date) ac_date, max(p_date) p_date
from (
select a.user_id, a.event_date pv_date, b.event_date ac_date, c.event_date p_date from
(select user_id, event_date from events where event_type='page_view'   and user_id is not null) a
left join
(select user_id, event_date from events where event_type='add_to_cart' and user_id is not null) b
  on a.user_id=b.user_id and a.event_date<=b.event_date
left join
(select user_id, event_date from events where event_type='purchase'    and user_id is not null) c
  on b.user_id=c.user_id and b.event_date<=c.event_date) d
group by user_id)e
)f;
```
Correct. Pushback an interviewer would give:
1. **Integer division got lucky.** `2*100/9` → Postgres truncates to `22` (true `22.2`). Use `*100.0` / `ROUND(...)`.
2. **3-way range self-join can explode** on big data → reduce to MIN(date) per stage first (O(n)).
3. **Readability** — 5 nested derived tables; CTEs read top-to-bottom.

### Refined version — MIN-date per stage + FILTER (most robust)
```sql
WITH stages AS (
  SELECT user_id,
         MIN(event_date) FILTER (WHERE event_type='page_view')   AS first_view,
         MIN(event_date) FILTER (WHERE event_type='add_to_cart') AS first_cart,
         MIN(event_date) FILTER (WHERE event_type='purchase')    AS first_purchase
  FROM events WHERE user_id IS NOT NULL
  GROUP BY user_id
),
flags AS (
  SELECT first_view IS NOT NULL                              AS viewed,
         first_cart IS NOT NULL AND first_cart >= first_view AS carted,
         first_purchase IS NOT NULL AND first_cart >= first_view
           AND first_purchase >= first_cart                 AS purchased
  FROM stages WHERE first_view IS NOT NULL
)
SELECT COUNT(*) FILTER (WHERE viewed)    AS users_viewed,
       COUNT(*) FILTER (WHERE carted)    AS users_carted,
       COUNT(*) FILTER (WHERE purchased) AS users_purchased,
       ROUND(COUNT(*) FILTER (WHERE carted)   *100.0/COUNT(*) FILTER (WHERE viewed))               AS view_to_cart_pct,
       ROUND(COUNT(*) FILTER (WHERE purchased)*100.0/NULLIF(COUNT(*) FILTER (WHERE carted),0))      AS cart_to_purchase_pct
FROM flags;
```

### My solution B — window running-max + transition flag (WORKS, but tie-fragile)
Idea: code stages 1/2/3, take running `MAX` of prior rows, flag a row when `stage = prior_max+1`.
```sql
WITH coded AS (
  SELECT user_id, event_date,
    CASE event_type WHEN 'page_view' THEN 1 WHEN 'add_to_cart' THEN 2 ELSE 3 END AS stage
  FROM events WHERE user_id IS NOT NULL
),
flagged AS (
  SELECT user_id, stage,
    max(stage) OVER (PARTITION BY user_id ORDER BY event_date, stage   -- TIEBREAK is mandatory
                     ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prior_max
  FROM coded
)
SELECT COUNT(DISTINCT user_id) FILTER (WHERE stage=1)                   AS users_viewed,
       COUNT(DISTINCT user_id) FILTER (WHERE stage=2 AND prior_max=1)   AS users_carted,
       COUNT(DISTINCT user_id) FILTER (WHERE stage=3 AND prior_max=2)   AS users_purchased
FROM flagged;
```
**Bug found while drilling:** without the `, stage` tiebreaker, users 1 & 6 (same-day view+cart)
get the cart sorted before the view → `prior_max` NULL → view→cart silently dropped.
Non-deterministic across runs/sessions. **Lesson: any window `ORDER BY` on a non-unique column needs a deterministic tiebreaker.**
Also `users_viewed` must filter `stage=1` (else cart-only user 3 is wrongly counted → 10 not 9).

### My solution C — recursive CTE chain-walk (WORKS, but wrong tool here)
```sql
WITH RECURSIVE base AS (
  SELECT *, max(event_type) OVER (PARTITION BY user_id ORDER BY event_date, event_type   -- tiebreak!
                                  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS maxi
  FROM (SELECT user_id, event_date,
          CASE event_type WHEN 'page_view' THEN 1 WHEN 'add_to_cart' THEN 2 ELSE 3 END AS event_type
        FROM events WHERE user_id IS NOT NULL) a
),
rec_cte AS (
  SELECT user_id, event_date, 1 AS level FROM base WHERE maxi=1
  UNION
  SELECT base.user_id, base.event_date, rec_cte.level+1
  FROM base JOIN rec_cte
    ON base.user_id=rec_cte.user_id AND base.event_date>=rec_cte.event_date AND base.maxi=rec_cte.level+1
)
SELECT count(distinct user_id) viewed,
       count(distinct case when level=2 then user_id end) carted,
       count(distinct case when level=3 then user_id end) purchased
FROM rec_cte;
```
Correct with tiebreak. **Without tiebreak it fails worst of all three: `7, 0, 0`.**
Verdict: recursion is overkill for a **fixed-depth (3-stage)** funnel. Reserve recursion for
**unbounded/dynamic depth**. For a fixed funnel, prefer solution A (robust) or B (cheap, big-data).

**Three approaches, when to use which:**
| Approach | Use when |
|---|---|
| MIN-date per stage (A) | default; bounded funnel, most robust |
| Window running-max (B) | bounded funnel + large data (single pass) — must tiebreak |
| Recursive walk (C) | funnel depth is **unknown/dynamic** |

---

## Curveball 2 — Retention triangle ("active in month N or later")

**Q.** Cohort = month of user's first event. Retention is **cumulative**: for cohort `C` and
offset `k`, count cohort users who purchased in month `C+k` **or any later month**. Monotonic
non-increasing. Output `cohort_month, cohort_size, month_offset, retained_users, retention_rate`.

**Key reduction:** "retained at offset k" ⟺ user's **last** purchase offset ≥ k. Collapse each
user to `max_purchase_offset`, then "explode" them across `generate_series(0, max_offset)` — a plain
`COUNT(*)` per (cohort, offset) *is* the suffix-sum, and it auto-drops zero offsets.

### Reference — LATERAL generate_series (clean: no window, no spine, no histogram)
```sql
WITH first_ev AS (
  SELECT user_id, DATE_TRUNC('month', MIN(event_date))::date AS cohort_month
  FROM events WHERE user_id IS NOT NULL GROUP BY user_id
),
sizes AS (SELECT cohort_month, COUNT(*) AS cohort_size FROM first_ev GROUP BY cohort_month),
max_off AS (
  SELECT f.cohort_month, e.user_id,
    (EXTRACT(YEAR  FROM AGE(DATE_TRUNC('month', MAX(e.event_date)), f.cohort_month))*12
   + EXTRACT(MONTH FROM AGE(DATE_TRUNC('month', MAX(e.event_date)), f.cohort_month)))::int AS max_offset
  FROM events e JOIN first_ev f ON f.user_id=e.user_id
  WHERE e.event_type='purchase' AND e.user_id IS NOT NULL
  GROUP BY f.cohort_month, e.user_id
)
SELECT m.cohort_month, s.cohort_size, g AS month_offset,
       COUNT(*) AS retained_users,
       ROUND(COUNT(*)::numeric / s.cohort_size, 2) AS retention_rate
FROM max_off m
JOIN sizes s ON s.cohort_month=m.cohort_month
CROSS JOIN LATERAL generate_series(0, m.max_offset) AS g
GROUP BY m.cohort_month, s.cohort_size, g
ORDER BY m.cohort_month, g;
```
Result: Jan `1.00 / 0.33 / 0.33`, Feb `0.67 / 0.33`, Mar `1.00`, Apr `1.00`.

**Lessons:**
- A window suffix-sum (`ORDER BY offset DESC, ROWS UNBOUNDED PRECEDING`) also works but needs a
  histogram + dense spine + COALESCE → uglier. If a window needs a spine + zero-fill, check whether a
  `generate_series` explosion or self-join does it flatter.
- Recursion works for the spine but is just hand-rolling `generate_series` → only worth it on Redshift
  (no `generate_series`).

---

## Side problem — longest consecutive chain from 1 (Table 1)

**Q.** Table `(row_id, id)` = `(1,3)(2,4)(3,1)(4,1)(5,2)(6,5)(7,3)(8,6)`. Longest run of consecutive
integers starting at 1, following increasing `row_id`. **This is where recursion is the RIGHT tool**
(unbounded depth).
```sql
WITH RECURSIVE t(row_id, id) AS (
  VALUES (1,3),(2,4),(3,1),(4,1),(5,2),(6,5),(7,3),(8,6)
),
walk AS (
  SELECT row_id, id AS val, 1 AS seq_len FROM t WHERE id = 1          -- anchor: value 1
  UNION ALL
  SELECT nxt.row_id, nxt.id, w.seq_len + 1
  FROM walk w JOIN t nxt ON nxt.row_id > w.row_id AND nxt.id = w.val + 1
)
SELECT max(seq_len) AS longest_sequence_from_1 FROM walk;   -- = 3 (chain 1→2→3)
```

---

## Durable lessons banked this session
1. **Tiebreak every window `ORDER BY` on a non-unique column.** Same-timestamp rows make
   `ROW_NUMBER`/`MAX OVER`/de-dup non-deterministic — different answers across runs, no error.
2. **Match recursion to UNBOUNDED depth.** Fixed-depth problems → single pass / self-join. Recursion
   for hierarchies, dynamic chains, or `generate_series`-less engines (Redshift).
3. **Force numeric division** (`*100.0`, `::numeric`, `ROUND`) — integer division silently truncates.
4. **"Active at offset ≥ k" → reduce to max offset per user, then explode** with `generate_series`;
   `COUNT` becomes a free suffix-sum.

## Queued curveballs
- C3 · Revenue Pareto — cumulative running share of completed revenue by user; flag top users making
  up the first 80% (the *good* use of `ROWS`).
- C4 · Month-over-month revenue growth % with `LAG` (handle first-month NULL).
- C5 · Login sessionization — collapse `logins` into sessions with a 30-min inactivity gap.
