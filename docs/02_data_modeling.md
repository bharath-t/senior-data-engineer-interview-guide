# 02 — Data Modeling & Database Design

**How to use this doc:** This is the reference for the **Data Modeling round** (and the modeling half of phone screens and system-design rounds). Read §1–§6 for the theory; then **rehearse the worked use-cases in §7 out loud** — design each schema cold, then check yourself. The use-cases are the highest-ROI part: modeling rounds are almost always "model *this* domain," not "define normalization."

> Companion to [01 — Data Engineering](01_data_engineering.md) (which has the vocabulary) and [17 — DE System Design](17_de_system_design_framework.md) (where the model is one step of a larger design). This doc is the deep-dive that was previously scattered across those two.

---

## Table of Contents

1. [Modeling Paradigms & OLTP vs OLAP](#1-modeling-paradigms--oltp-vs-olap)
2. [Dimensional Modeling — Facts & Dimensions](#2-dimensional-modeling--facts--dimensions)
3. [Slowly Changing Dimensions (SCD 0–6)](#3-slowly-changing-dimensions-scd-06)
4. [Bridge Tables & Many-to-Many with Time-Validity](#4-bridge-tables--many-to-many-with-time-validity)
5. [Normalize vs Denormalize — When & the Cost](#5-normalize-vs-denormalize--when--the-cost)
6. [Partitioning a Large Fact Table vs Query Patterns](#6-partitioning-a-large-fact-table-vs-query-patterns)
7. [Worked Use-Cases (rehearse these)](#7-worked-use-cases-rehearse-these)
8. [Interview Cheat Lines](#8-interview-cheat-lines)

---

## 1. Modeling Paradigms & OLTP vs OLAP

The first move in any modeling question: **clarify whether you're modeling the operational system (OLTP) or the analytical layer (OLAP).** Same domain, opposite shapes.

| | OLTP (operational) | OLAP (analytical / warehouse) |
|---|---|---|
| Optimized for | Many small **writes**, point lookups | Large **reads**, scans, aggregations |
| Shape | **Normalized** (3NF), no redundancy | **Denormalized** (star schema), wide tables |
| Keys | Natural/business keys, FKs everywhere | **Surrogate keys**, few joins |
| Engine | Row store (Postgres, Aurora, MySQL) | Columnar / MPP (Redshift, Snowflake, BigQuery) |
| Anomaly concern | Update/insert/delete anomalies → normalize | None — data is append-mostly, history is the point |

**The three main paradigms to name:**

- **Normalized (3NF / Inmon)** — one fact, one place. OLTP and the warehouse staging/integration layer. Removes redundancy; pays with joins.
- **Dimensional (Kimball, star schema)** — facts + dimensions. The analytics serving layer. The default answer in a DE modeling round.
- **Data Vault** — hubs/links/satellites; auditable, source-agnostic integration layer for large enterprises. Mention as breadth; rarely the asked-for answer.
- **One Big Table (OBT) / wide denormalized table** — flatten facts + dims into one wide table (no joins). Common in modern columnar warehouses (Redshift/Snowflake/BigQuery) and for ML feature tables. Pro: fastest reads, dead-simple for consumers. Con: redundancy, re-process on any dim change. A real alternative to star when storage is cheap and joins are the bottleneck — "**OBT vs star vs snowflake vs Data Vault**" tradeoff questions (Netflix) expect you to weigh it, not just default to star.

> **Normal forms, fast:** 1NF = atomic values, no repeating groups. 2NF = 1NF + no partial dependency on part of a composite key. 3NF = 2NF + no transitive dependency (non-key → non-key). "The key, the whole key, and nothing but the key."

<details>
<summary><b>Worked example — 1NF → 2NF → 3NF on one Orders table</b> (for a cold fundamentals probe, e.g. Arcesium)</summary>

**Unnormalized** — one row tries to hold everything; `Products` is a list:

| OrderID | CustomerName | Products | CustPhone |
|---|---|---|---|
| 1 | Bharath | Laptop, Mouse | 555-1234 |
| 2 | Asha | Keyboard | 555-9999 |

**1NF — atomic values, no repeating groups.** Split the `Products` list into one row per product. Key becomes composite **(OrderID, Product)**:

| OrderID | CustomerName | Product | CustPhone |
|---|---|---|---|
| 1 | Bharath | Laptop | 555-1234 |
| 1 | Bharath | Mouse | 555-1234 |
| 2 | Asha | Keyboard | 555-9999 |

**2NF — no partial dependency.** `CustomerName`/`CustPhone` depend only on `OrderID`, not the whole key (OrderID, Product) → split:

`Orders(OrderID, CustomerName, CustPhone)` + `OrderItems(OrderID, Product)`

**3NF — no transitive dependency.** If `Orders` also held `City` and `Zip`, then `OrderID → City → Zip` (Zip depends on City, a non-key column) → break customer facts out:

`Orders(OrderID, CustomerID)` + `Customers(CustomerID, CustomerName, City, Zip)`

**Mnemonic:** 1NF = atomic columns · 2NF = whole key · 3NF = nothing but the key.

**The DE follow-up they're really probing:** *"When do you break this on purpose?"* → OLTP normalizes to 3NF to protect concurrent writes; analytics **denormalizes** (star dims hold name+city+zip together) to avoid join latency — see [§5](#5-normalize-vs-denormalize--when--the-cost). A snowflake schema is just the 3NF-ified dimension.

</details>

---

## 2. Dimensional Modeling — Facts & Dimensions

### Fact tables

A fact = a **measurement at a grain**. The single most important decision is **declaring the grain** — "one row per ____" — and never mixing grains in one table.

**Three fact types:**

| Type | One row per | Example | Measures |
|---|---|---|---|
| **Transaction** | event occurrence | one order line, one click | additive (amount, qty) |
| **Periodic snapshot** | entity per period | account balance per day | semi-additive (balance) |
| **Accumulating snapshot** | process instance, **updated** as it progresses | an order with request/ship/deliver timestamps | lag/duration measures |

**Measure additivity** (interviewers probe this):
- **Additive** — sums across all dimensions (revenue, quantity). Most measures should be.
- **Semi-additive** — sums across some dims but **not time** (balances, inventory levels — you average or take period-end over time, not sum).
- **Non-additive** — never sum (ratios, percentages, unit price). Store the components and compute the ratio at query time.

**Degenerate dimension** — a dimension attribute with no dimension table, stored on the fact itself (e.g., `order_id`, `invoice_number`). Keep it on the fact as a degenerate dim; don't build a one-column dimension for it.

### Dimension tables

Wide, descriptive, **fewer rows** than facts. Use **surrogate keys** (integer PK) so the warehouse is insulated from source key changes and so SCD2 can version a business key.

- **Conformed dimension** — the same dimension (same surrogate keys, same meaning) shared across multiple fact tables (e.g., `dim_date`, `dim_customer` used by orders, returns, and clicks). Conformance is what lets you join facts together (drill across). A senior signal.
- **Role-playing dimension** — one physical dimension referenced multiple times with different meaning (`dim_date` as order_date, ship_date, delivery_date — via views or aliases).
- **Junk dimension** — collapse several low-cardinality flags/indicators (is_gift, payment_type, channel) into one small dimension instead of many tiny columns/dims on the fact.
- **`dim_date`** — always a physical, pre-built date dimension (with weekday, fiscal period, holiday flags). Never compute calendar logic at query time across a giant fact.

### Star vs Snowflake

| | Star | Snowflake |
|---|---|---|
| Dimensions | Denormalized, flat | Normalized into sub-dimensions |
| Joins | Fewer (1 hop) | More (multi-hop) |
| Read speed | Faster | Slower |
| Storage | Slightly more | Slightly less |
| Default for analytics | **Yes** | Only when a dim is huge/volatile enough to justify it |

**Default to star.** Snowflaking is a deliberate exception (e.g., a multi-million-row product dim where category attributes change often), not a default.

---

## 3. Slowly Changing Dimensions (SCD 0–6)

How you handle a dimension attribute changing over time. The interview centerpiece is **Type 2**, and knowing **Type 4** separates seniors.

| Type | Strategy | History? | Use when |
|---|---|---|---|
| **0** | Retain original; never change | Frozen | Immutable attrs (date of birth, original signup source) |
| **1** | Overwrite in place | **None** | Corrections; history doesn't matter |
| **2** | **New row per change** + `valid_from`/`valid_to`/`is_current` | Full, in-table | The default when history matters |
| **3** | Add a "previous value" column | Limited (1 prior) | Need only current + immediately-prior |
| **4** | Current-only dim + **separate history table** | Full, offloaded | Attribute changes **rapidly**; most queries want current |
| **6** | Hybrid 1+2+3 (current col on every version row) | Full + fast current | Want as-was *and* as-is on one join |

### Type 2 — the workhorse

```
dim_customer
 cust_sk | cust_id | tier   | city   | valid_from | valid_to   | is_current
 101     | C1      | Silver | London | 2023-01-01 | 2024-06-01 | false
 102     | C1      | Gold   | London | 2024-06-01 | 9999-12-31 | true
```

- Facts join on the **surrogate key** (`cust_sk`), so a fact captures the attribute value **as it was at event time** ("Silver when they ordered, even if Gold now"). This is the whole point — and the answer to "how do historical orders stay correct when something changes."
- `is_current` flag (or `valid_to = 9999-12-31`) for the "current view."
- dbt does this for you via **snapshots** (`dbt_valid_from`/`dbt_valid_to`) — see [10](10_dbt_deep_dive.md).

### Type 4 — the rapidly-changing case (mini-dimension)

When an attribute changes so often that Type 2 would explode the dimension (e.g., a customer's credit-score band, age band, or activity status), pull the **volatile attributes into their own small "mini-dimension"** that the fact joins to directly. The main customer dim stays stable; the mini-dim holds the bands, and the fact points at whichever band was true at event time. If they say "mini-dimension," that's Type 4.

> **Distinguish Type 4 vs Type 6 if pushed:** Type 4 = separate history/mini-dim table. Type 6 = one table carrying both the versioned rows *and* a "current value" column on each.

### 3.5 Bitemporal Modeling (knowledge time vs effective time)

SCD2 tracks **one** time axis (when an attribute was true). **Bitemporal** tracks **two** — the senior/fintech extension, and the **signature Arcesium concept**:

- **Effective / valid time** — when the fact is true in the *real world* (e.g., an address change effective June 1).
- **Knowledge / system / transaction time** — when the *system learned* it (e.g., we were told June 10, backdated to June 1).

Two pairs of dates: `valid_from/valid_to` **and** `knowledge_from/knowledge_to`. This answers **"as-of" / point-in-time** questions *two* ways:
- *"What was the balance **actually effective** on date X?"* (valid time)
- *"What did we **believe** the balance was, **as we knew it** on date X?"* (knowledge time)

**Why it matters (the kicker):** it lets you **reproduce exactly what a report would have shown on a past run date** ("as-known-then") even after **backdated corrections** — a plain SCD2 cannot. Essential for audit trails, regulatory restatements, trade corrections, and late/back-dated data. Common in finance, insurance, accounting.

> Example: a trade booked at qty 100 is corrected to 110 on June 10, effective the original June 1 trade date. Bitemporal keeps both — the *old* row (`knowledge_to` = June 10) so a June 5 regulatory report still reproduces "100," and the *new* row (effective June 1, `knowledge_from` June 10) so today's position shows 110.

---

## 4. Bridge Tables & Many-to-Many with Time-Validity

When a relationship is **many-to-many** you can't put a foreign key on either side. You need an **associative / bridge table**. When that relationship **changes over time**, add validity columns.

### The pattern: customer ↔ segment over time

A customer belongs to many segments; a segment has many customers; **and** membership starts/ends over time.

```
dim_customer            dim_segment           bridge_customer_segment
 cust_sk | ...          seg_sk | name          cust_sk | seg_sk | valid_from | valid_to | is_current
                                               101     | 5      | 2023-01-01 | 2024-03-01 | false
                                               101     | 5      | 2024-06-01 | 9999-12-31 | true   (re-joined)
                                               101     | 9      | 2024-01-01 | 9999-12-31 | true
```

Key points to volunteer:
- The bridge holds the **two surrogate keys + the time-validity columns** (`valid_from`, `valid_to`, `is_current`). It's effectively an SCD2 *on the relationship*.
- **Point-in-time query:** to get a customer's segments as of date `D`, filter `D >= valid_from AND D < valid_to`. To get "now," filter `is_current`.
- **Double-counting trap:** joining a fact through a M2M bridge **fans out** rows — a $100 order for a customer in 3 segments becomes 3 × $100 if you sum naively. Handle with either (a) a **weighting/allocation factor** column on the bridge (weights sum to 1 per customer) so allocated revenue is correct, or (b) explicit `COUNT(DISTINCT)` / pre-aggregation. Naming this fan-out risk unprompted is a strong senior signal.
- Other classic M2M bridges: student↔course, account↔owner, patient↔diagnosis, product↔promotion.

---

## 5. Normalize vs Denormalize — When & the Cost

- **Normalize → split** tables to remove redundancy (more tables, joins at read). OLTP + warehouse staging.
- **Denormalize → pre-join/merge** into wider tables (fewer joins, accept redundancy). OLAP serving layer.

> Mnemonic: **Normalize = split apart** (write-safe, join later). **Denormalize = join up front** (read-fast, duplicate data).

**When to denormalize, and the cost — a concrete case:**

> A reporting dashboard joins `fact_orders → dim_customer → dim_geography → dim_region` on every query, and the geography/region hop dominates runtime at scale. **Denormalize** the region attributes (`region_name`, `country`) directly onto `dim_customer` (a flattened/star dim instead of snowflaked). **Benefit:** one fewer join per query, materially faster reads. **Cost:** (1) **storage** — region name repeated on every customer row; (2) **update anomaly risk** — if a region is renamed you must update many rows, not one (mitigated because dims are batch-rebuilt, not edited in place); (3) **write/ETL complexity** — the load job now maintains the redundancy. In analytics the read win almost always wins because storage is cheap and dims are rebuilt, not transactionally updated.

The senior framing: **denormalization trades write-side simplicity and storage for read latency** — defensible in OLAP, dangerous in OLTP (where concurrent writes make the anomalies real).

---

## 6. Partitioning a Large Fact Table vs Query Patterns

Question form: *"Fact table grows 2 TB/day — how do you partition?"* The answer is **driven by the query pattern**, not chosen in a vacuum.

**Choose the partition key from how the table is queried:**
- **Time** (date / hour) is the default partition key for facts — almost all analytics filter by a date range, so date-partitioning gives **partition pruning** (scan 1 day, not 2 years). Daily for 2 TB/day; hourly if intra-day queries dominate.
- **Secondary partition / clustering** by the next-most-common filter or join key (e.g., `region`, `event_type`) — but beware **over-partitioning**: too many small partitions = small-files problem + metadata overhead. Rule of thumb: target partition sizes around **128 MB–1 GB**, not thousands of tiny ones.
- On lakehouse formats, prefer **clustering / Z-Order / liquid clustering** ([11](11_lakehouse_table_formats.md)) over deep physical partitioning for high-cardinality columns.

**How it interacts with queries (the part they're testing):**
- Partition key **matches the common filter** → pruning, huge speedup. Partition by a column queries *don't* filter on → no pruning, you've just made small files.
- Partition column should be **low-to-moderate cardinality** (date, region) — never a high-cardinality key like `user_id` (millions of partitions).
- Join keys benefit from **bucketing/clustering**, not partitioning.
- Retention/GDPR: date partitions make **drop-by-partition** cheap (drop a day vs delete-scan).

> Senior answer in one line: *"Partition by event_date for pruning since every query is time-bounded, optionally sub-cluster by the next-most-selective filter, size partitions to ~hundreds of MB to avoid small files, and never partition on a high-cardinality key like user_id."*

---

## 7. Worked Use-Cases (rehearse these)

Design each cold (whiteboard/out loud), then compare. These mirror the actual modeling-round prompts.

> **Deeper reps by domain:** [`data_modeling_practice/`](data_modeling_practice/) has one doc
> each for ride-hailing, food delivery, streaming, cloud storage, and social media — same
> scope→clarify→facts→dims→gotcha drill format as this section, one level more worked-out per
> domain, two companies compared per doc.

### UC1 — E-commerce: pricing over time, orders, returns

**The trap:** "If a product's price changes, how do historical orders stay correct?"

**Answer — snapshot the price onto the immutable order line.** Never compute an order's value by joining to a current price.

```
dim_product (SCD2)         fact_order_line  (grain: one row per product per order)
 prod_sk | prod_id | name   order_line_sk | order_id(dd) | prod_sk | cust_sk | date_sk
 (price NOT here if          | qty | unit_price_at_sale | discount | line_amount
  volatile → see below)      ^^^ price SNAPSHOT copied in at order time (immutable)
```

- **`unit_price_at_sale` is copied onto the fact at order time** → the order is permanently correct regardless of later price changes. This is the answer they want you to *volunteer*.
- Track the **price list** itself as either SCD2 on `dim_product` (`valid_from/valid_to`) or a separate `dim_price`/price-history table if prices change very frequently (Type 4 reasoning).
- **Returns**: model as a **separate fact** (`fact_return`, grain one row per returned line, negative quantity/amount) referencing the original `order_line_sk` — don't mutate the order fact. Keeps both events auditable.
- **Inventory**: a **periodic snapshot fact** (one row per product per location per day, on-hand qty) — semi-additive.

### UC2 — Clickstream star schema

- **Grain:** **one row per event (click/page-view)** — declare it first.
- **`fact_clickstream`:** `event_sk`, FKs (`user_sk`, `date_sk`, `time_sk`, `page_sk`, `device_sk`, `geo_sk`, `campaign_sk`), degenerate `session_id`, measures (`dwell_ms`, `is_bounce`). High volume → **partition by event_date**, columnar.
- **Dimensions:** `dim_user` (SCD2 — plan/segment changes over time), `dim_page`, `dim_device`, `dim_geo`, `dim_campaign`, `dim_date`/`dim_time`.
- **Sessionization** is *derived* (gap > 30 min, see [03 P05](03_advanced_sql.md)) → can be a `fact_session` accumulating/periodic rollup (grain: one row per session) built on top.
- SCD: user attributes that matter historically (acquisition channel, plan tier) → **Type 2** so you analyze behavior *as the user was at the time*.

### UC3 — Ride-booking schema (also a phone-screen favorite)

Operational (OLTP) shape — keys + indexing is the point:

```
users(user_id PK, ...)            drivers(driver_id PK, status, rating, ...)
vehicles(vehicle_id PK, driver_id FK, ...)
trips(trip_id PK, rider_id FK, driver_id FK, vehicle_id FK,
      request_ts, accept_ts, pickup_ts, drop_ts,
      pickup_lat, pickup_lng, drop_lat, drop_lng,
      distance_km, fare_amount, surge_mult, status)
```

- **Keys:** `trip_id` surrogate PK; FKs to rider/driver/vehicle. `vehicle` is its **own table**, not columns on driver (a driver swaps cars; a fleet car has many drivers — M2M over time → a `driver_vehicle` bridge if needed).
- **Indexing — driven by access pattern:** index `(rider_id, request_ts)` and `(driver_id, request_ts)` for "my trips" lookups; index `status` (or partial index on active statuses) for the dispatch query; **geospatial** index (PostGIS GiST / geohash / H3) for "nearby drivers."
- **Live driver location is NOT a normalized SQL table** — it's a hot KV/geo store (Redis GEO / H3), overwritten per ping. Location *history* is an append-only time-series, partitioned by day. (See the location-tables discussion: live serving store vs ping history vs analytical fact are three different models.)
- **Analytical side:** `fact_trip` (grain one completed trip) with pickup/drop geo as attributes + driver/rider SCD2 dims.

### UC4 — Customer ↔ segment over time (temporal M2M)

Straight application of [§4](#4-bridge-tables--many-to-many-with-time-validity): `bridge_customer_segment(cust_sk, seg_sk, valid_from, valid_to, is_current[, weight])`. Volunteer the **fan-out / double-counting** risk and the **weighting** fix before they ask.

### UC5 — Financial positions & reconciliation (Arcesium / fintech)

Domain: trades, positions, reconciliation, corporate actions.
- **Position as-of-date** — model `fact_transaction(account, security, qty_signed, price, trade_ts)` where **+qty = buy, −qty = sell**; **current position = `SUM(qty_signed) WHERE trade_date <= :as_of GROUP BY account, security`**. This is the "signed-quantity position" query Arcesium asks. A **periodic-snapshot fact** (one row per account per security per day) is the pre-aggregated serving form.
- **Reconciliation** — compare two datasets (our trades vs broker/fund-admin) → a recon fact of matched / unmatched / discrepancy, keyed on a business match key; model the **break** (discrepancy) + a resolution status.
- **Corporate actions** (splits/dividends/mergers) retroactively adjust positions → use **bitemporal** ([§3.5](#35-bitemporal-modeling-knowledge-time-vs-effective-time)) so historical positions restate correctly.
- **Security master** = a conformed SCD2 dimension for instruments. Multi-currency → store native + base-currency conversion (rate as-of trade date).

### UC6 — Playback / event telemetry (Netflix-style)

- **Grain: one row per playback session per title** — `fact_playback_session(member_sk, playback_session_id, title_sk, date_sk, device_sk, watch_ms, rebuffer_ms, bitrate, …)`. PK `(member_id, playback_session_id, title_id)` — **never `(member_id, event_ts)`** (events retry/duplicate; the session id is the stable key). **Dedup retried events** on ingest.
- QoE measures (rebuffer rate, play delay, VMAF — see [19 §5](19_product_analytical_sense.md)) live at this grain.
- Partition by `event_date`; subscriber attributes via SCD2; schema-evolve for new event fields without breaking consumers ([18 §3](18_data_architecture_platform.md)).

---

## 8. Interview Cheat Lines

- "First — are we modeling the **operational system or the analytical layer**? They're opposite shapes." *(clarify before drawing)*
- "Let me **declare the grain**: one row per ____." *(always, for any fact)*
- "Price changes? I **snapshot `unit_price_at_sale` onto the order line** so history stays correct — don't join to current price." *(UC1)*
- "History matters here → **SCD2** with `valid_from/valid_to`; facts join on the **surrogate key** to get the as-was value."
- "It changes too fast for SCD2 → **Type 4 mini-dimension** so the main dim stays stable."
- "M2M with time → **bridge table with validity columns**; watch the **fan-out**, fix with a weighting factor."
- "Denormalize for read latency — cost is storage + update anomalies, acceptable in OLAP because dims are rebuilt, not edited."
- "Partition by **event_date** for pruning since every query is time-bounded; never partition on a high-cardinality key."
