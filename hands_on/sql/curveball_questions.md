# SQL Curveball Drills — Questions

Senior/lead practice problems that go *beyond* the 15 standard patterns in
`docs/03_advanced_sql.md`. Attempt these **cold** in DBeaver before peeking at
`curveball_solutions.md`.

Data: load `00_setup_all.sql` into local Postgres.

Tables: `users`, `orders`, `events`, `employees`, `logins`.

---

## C1 · Funnel conversion with ordering   *(difficulty: medium)*

Using `events`, build the 3-step funnel **page_view → add_to_cart → purchase**, but a user only
counts at a later stage if they did it **on or after** the date of the previous stage:
- **viewed** — has any `page_view`
- **carted** — has an `add_to_cart` on/after their first `page_view`
- **purchased** — has a `purchase` on/after their first qualifying `add_to_cart`

Output a single row: `users_viewed, users_carted, users_purchased, view_to_cart_pct, cart_to_purchase_pct`.
Exclude anonymous events (`user_id IS NULL`). Percentages rounded.

> Trap: the naive 3× independent `COUNT(DISTINCT) FILTER` ignores ordering — someone who bought
> before ever carting would wrongly count as converted.

---

## C2 · Retention triangle — "active in month N or later"   *(difficulty: hard)*

Cohort = month of a user's **first event** (any type, exclude `NULL` users). Retention is
**cumulative**: for cohort `C` and offset `k`, `retained_users` = cohort users who made at least one
`purchase` in month `C+k` **or any later month**. (So it's monotonically non-increasing in `k`.)

Output, ordered by cohort then offset: `cohort_month, cohort_size, month_offset, retained_users, retention_rate`.
Only emit offsets where `retained_users > 0`. `retention_rate = ROUND(retained/cohort_size, 2)`.

> Trap: `COUNT(DISTINCT user_id)` grouped by activity month gives the *point-in-time* version (P14).
> Cumulative means "last purchase offset ≥ k". Think: reduce each user to one number, then fan out.

---

## Side problem · Longest consecutive chain from 1   *(recursion practice)*

Given a table `(row_id, id)` with values
`(1,3) (2,4) (3,1) (4,1) (5,2) (6,5) (7,3) (8,6)`, find the length of the longest run of
**consecutive integers starting at 1** (1,2,3,…) where each next value sits at a **higher `row_id`**.

> This is where recursion is the *right* tool — depth is unbounded/unknown.

---

## C3 · Revenue Pareto (80/20)   *(difficulty: hard)* — QUEUED

Using `completed` orders only, rank users by total revenue descending. Produce a running
**cumulative share** of total revenue, and flag the set of top users that together make up the
**first 80%** of revenue (i.e. include each user until cumulative share first reaches/*exceeds* 80%).

Output per qualifying user: `user_id, user_revenue, cumulative_revenue, cumulative_pct, is_top_80`.

> Focus: the *good* use of a window frame — `SUM(...) OVER (ORDER BY revenue DESC ROWS UNBOUNDED
> PRECEDING)` for the running total, then divide by the grand total. Watch the boundary: "first
> reaches 80%" means the user that crosses the line is included.

---

## C4 · Month-over-month revenue growth   *(difficulty: medium-hard)* — QUEUED

For `completed` orders, compute monthly total revenue (Jan–May 2024), then month-over-month growth %:
`(this_month - prev_month) / prev_month`. Output `month, revenue, prev_revenue, mom_growth_pct`.

> Traps: first month's `prev_revenue` is NULL → growth is NULL (not 0); `LAG` over an ordered
> monthly aggregate; force numeric division. Bonus: what if a month has zero orders — does it appear?

---

## C5 · Login sessionization   *(difficulty: hard)* — QUEUED

Collapse the `logins` table into **sessions**: consecutive logins by the same user belong to the same
session unless the gap from the previous login exceeds **30 minutes**, which starts a new session.

Output per session: `user_id, session_start, session_end, login_count, session_minutes`.

> Trap: this is gaps-and-islands on **timestamps**, not dates. Use `LAG(login_at)` to measure the gap,
> a boolean "new session" flag, then a running `SUM` of that flag as the session id. Tiebreak the
> `ORDER BY` if timestamps can tie.
