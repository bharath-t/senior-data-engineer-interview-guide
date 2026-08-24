# Data Modeling Practice — Food Delivery (Swiggy, Zomato)

Quick-drill format: scope → clarify → who/what/when/where → facts (grain first) → dims → gotcha.
Companion to [02 — Data Modeling](../02_data_modeling.md).

## 1. Scope

Default: **order lifecycle** — browse → cart → place order → restaurant accepts/prepares →
delivery partner picks up → delivered → rate. Exclude the recommendation/search ranking system
and the restaurant-onboarding/menu-CMS system unless asked.

## 2. Clarifying questions

- Single-restaurant cart only, or can one order span multiple restaurants?
- Scheduled orders (order now, deliver at 7pm)?
- Subscription layer in scope (Swiggy One / Zomato Gold — free delivery, discounts)?
- Quick-commerce in scope (Instamart / Blinkit-style)? Different SLA and a different fact
  grain (promised_time vs actual_time becomes a first-class measure, not an afterthought).

## 3. Who / what / when / where

| | |
|---|---|
| Who | customer, restaurant, delivery partner |
| What | order placed, accepted, prepared, picked up, delivered, cancelled |
| When | ordered_at, accepted_at, picked_at, delivered_at |
| Where | customer address, restaurant location, delivery partner geo |

## 4. Facts — grain first

- **`fct_order`** — grain: one row per order (header). Measures: item_count, order_value,
  discount_amt, delivery_fee, platform_fee.
- **`fct_order_item`** — grain: one row per line item per order. Measures: qty, unit_price,
  item_discount. This is the star-vs-snowflake decision point: `dim_product` can stay flat
  (star) or split product-detail vs product-category into two tables (snowflake) — say you'd
  default to star unless the category hierarchy is deep and independently queried.
- **`fct_delivery`** — grain: one row per delivery assignment, **not** one per order. A
  delivery partner can be reassigned mid-flight (partner cancels, reassigned) — decoupling
  delivery ops from order economics lets you model retries without corrupting the order fact.
  Measures: pickup_to_delivery_time, distance_km.
- **`fct_rating`** — two independent ratings per order: food rating (→ restaurant) and
  delivery rating (→ partner). Don't collapse into one row; they measure different things and
  get aggregated separately.

## 5. Dimensions

`dim_customer` (SCD2 — address), `dim_restaurant` (SCD2 — menu changes, average rating drifts),
`dim_product`/menu item (**SCD2 — see gotcha below**), `dim_delivery_partner`, `dim_date`.

## 6. Cardinality

customer 1 : N orders · order 1 : N order_items · order 1 : N deliveries (reassignment case,
usually 1) · order 1 : 2 ratings (food + delivery).

## 7. The gotcha to say unprompted

**Menu item price changes over time, and the fact must not depend on a join to get it right.**
If `dim_product.price` is mutable and `fct_order_item` doesn't store the price paid, then
re-running "revenue last quarter" after a price change gives a wrong answer — you'd be pricing
old orders at today's price. Two correct fixes, name both: (a) SCD2 on `dim_product` so the
order joins to the price-as-of-order-time row via the correct surrogate key, or (b) simpler and
usually sufficient — just store `unit_price` as a measure directly on `fct_order_item` at
write time, so the fact is self-contained and never needs the dimension for pricing history.
Prefer (b) unless you also need to analyze "how did the item's attributes (not just price)
look at order time" — that's when SCD2 earns its complexity.

## 8. One query to have ready

Restaurant revenue net of discounts, by day:

```sql
SELECT r.restaurant_id, date_trunc('day', o.ordered_at) AS day,
       SUM(oi.qty * oi.unit_price - oi.item_discount) AS net_revenue
FROM fct_order o
JOIN fct_order_item oi ON oi.order_id = o.order_id
JOIN dim_restaurant r ON r.restaurant_id = o.restaurant_id
WHERE o.status = 'delivered'
GROUP BY r.restaurant_id, date_trunc('day', o.ordered_at);
```
