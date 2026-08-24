# Data Modeling Practice — Ride Hailing (Uber, Ola)

Quick-drill format: scope → clarify → who/what/when/where → facts (grain first) → dims → gotcha.
Companion to [02 — Data Modeling](../02_data_modeling.md) §7 UC3 (shorter version of this same domain).

## 1. Scope

Default assumption unless told otherwise: **the ride lifecycle only** — request → match →
ride → payment → rating. Explicitly state you're excluding driver onboarding/verification,
promotions engine, and support/ticketing unless the interviewer wants the whole platform.

## 2. Clarifying questions (ask before drawing anything)

- Single rides only, or also pooling/shared rides? (Pooling changes the fact grain — a ride
  can now have N riders, not 1.)
- Support scheduled/future bookings, or on-demand only?
- Multiple payment methods / split fare on one ride?
- Ola-specific: are rentals/outstation trips in scope? (Different fare model, no "drop-off
  matched to nearest driver" step.)
- Do we need live driver location/ETA (a streaming/near-real-time concern) or just post-trip
  analytics facts?

## 3. Who / what / when / where

| | |
|---|---|
| Who | rider, driver, vehicle |
| What | request, match/accept, arrive, start, complete, cancel, payment, rating |
| When | requested_at, matched_at, pickup_at, dropoff_at |
| Where | pickup_lat/lng, dropoff_lat/lng, city/region |

## 4. Facts — grain first, then decide how many

- **`fct_ride`** — grain: one row per completed or cancelled ride (an **accumulating snapshot
  fact** — one row created at request, columns updated in place as milestones land:
  requested_at, matched_at, pickup_at, dropoff_at). Measures: distance_km, duration_min,
  fare_amount, surge_multiplier, wait_time_sec, cancel_reason (nullable).
- **`fct_payment`** — grain: one row per payment transaction. Separate from `fct_ride` because
  split-fare and refund/retry attempts multiply independently of the ride grain (1 ride : N
  payments, not 1:1).
- **`fct_rating`** — grain: one row per rating given. Two rows per ride (rider→driver,
  driver→rider), not one.
- Optional if funnel/cancellation-reason analysis matters more than the exec-summary view:
  **`fct_ride_status_change`**, grain = one row per state transition, instead of collapsing
  everything into the accumulating snapshot. Name both patterns and say which one you'd pick
  and why — that's the actual signal, not memorizing the term.

## 5. Dimensions

`dim_rider` (SCD2 — home address, default payment method), `dim_driver` (SCD2 — assigned
vehicle, rating tier, city), `dim_vehicle`, `dim_location`/`dim_city`, `dim_date`, `dim_promo`
(SCD1 is usually fine — promo terms don't need historical joins the way price does).

## 6. Cardinality

rider 1 : N rides · driver 1 : N rides · ride 1 : N payments (split fare) · ride 1 : 2 ratings.

## 7. The gotcha to say unprompted

**Accumulating snapshot vs event fact is the actual decision point**, not a trivia term to
drop. If asked "why not just log every status change as its own fact row" — accumulating
snapshot wins for "how long does the average ride take end-to-end" (one row, subtract two
columns); event fact wins for "where in the funnel do rides get abandoned" (need every
transition, including ones that never reach `dropoff_at`). A senior answer picks one for the
stated use case instead of hedging with both by default.

## 8. One query to have ready

Driver earnings per day, net of platform fee:

```sql
SELECT driver_id, date_trunc('day', dropoff_at) AS day,
       SUM(fare_amount * (1 - platform_fee_pct)) AS net_earnings
FROM fct_ride
WHERE status = 'completed'
GROUP BY driver_id, date_trunc('day', dropoff_at);
```
