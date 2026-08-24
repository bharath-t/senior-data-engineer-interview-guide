# Data Modeling Practice — Streaming (Netflix, YouTube, JioStar/Hotstar, Roku)

## Baseline: analytics platform for a 100M-user streaming product

Run the habit: **grain → dims → measures → SCD → physical layer**, and say the physical
layer unprompted.

**Scope + scale first (30 seconds).** "100M users, thousands of action types, three event
families — UI interactions with content tiles, channel-app behavior, and ads. Assume ~100
events/user/day → ~10B events/day, ~100K+ events/sec peak, TBs/day raw. That volume drives
every design choice below."

**Raw log schema** — one event = one JSON/Avro record:

| Group | Attributes |
|---|---|
| Identity | `event_id` (dedup key), `device_id`, `account_id` (surrogate), `session_id`, `profile_id` |
| Time | `event_ts` (client), `server_ts` (skewed clocks), timezone |
| Where | `app/channel_id`, `page_id`, `page_type`, `referrer_page_id` |
| **Position** | `row_id`, `row_position`, `tile/content_id`, `col_position` — without row/col coordinates you cannot answer the row-CTR question; grids are dynamic so position must be captured **at render time** |
| What | `action_type` (impression, focus, click, launch, play_start, play_stop, ad_impression, ad_click…) |
| Context | device model, firmware, network type, ad_id/creative_id/campaign_id for ad events |

**PII: name/address do NOT belong in behavioral logs.** Logs carry a pseudonymous
`account_id` surrogate only. PII lives in the account dimension in a separate,
access-controlled store; the surrogate↔PII mapping is one table, which is also what makes
GDPR/CCPA deletion tractable — delete/anonymize the mapping, the 10B-row event history is
already pseudonymous. Encrypt at rest, mask in non-prod.

**Model — separate facts per business process.** One giant interaction fact is the junior
answer. Browsing, playback, ads, and subscription have different grains, different measures,
different query patterns — split them:

- **`fct_ui_interaction`** — grain: *one row per UI event (impression/focus/click) per tile
  per session*. Measures: none really (factless-ish; counts are the metric). This answers
  CTR and navigation.
- **`fct_playback_session`** — grain: *one row per playback session per profile per content*.
  Measures: watch_duration (additive), buffer_count, completion_pct (non-additive — store
  numerator/denominator).
- **`fct_ad_event`** — grain: *one row per ad event (impression/click/quartile)*. Revenue
  measures live here, not on UI events.
- **`fct_session`** — grain: *one row per session*: start/end, duration, pages_viewed,
  app_launches, time_to_first_play. This is the "time spent on device" answer, precomputed.
- **`fct_subscription_event`** — transaction fact for signup/renewal/cancel (mrr_delta).

Dims: `dim_account` (SCD2 — plan, country; PII segregated), `dim_device`, `dim_content`,
`dim_channel_app`, `dim_page`, `dim_date`/`dim_time`. Facts carry the SCD2 surrogate key so
history joins as-of.

**Granularity at 100M users: raw or aggregated?** (trap question — the answer is BOTH,
layered)

- **Bronze**: raw logs, immutable, partitioned by `event_date` (hourly sub-partition or
  compacted hourly files at this volume). Source of truth; new questions get answered from
  here later.
- **Silver**: the event-grain facts above — deduped by `event_id`, sessionized, conformed
  keys. Keep **event grain** — pre-aggregating here destroys the ability to answer next
  quarter's question.
- **Gold**: aggregates the dashboards actually read — `agg_tile_daily` (page_id, row_pos,
  col_pos, content_id, impressions, clicks), `agg_page_daily`, `agg_transition_daily`.
  Dashboards never scan 10B raw rows.

"Raw *or* aggregated" is a false choice — model event grain, **serve** aggregates.

**Physical layer (say this unprompted).** Parquet/Delta (or Iceberg) on S3. Partition every
fact by `event_date` — all metric queries are date-bounded so they prune; never wrap
functions around the partition column. High-volume facts: compaction/OPTIMIZE for small
files, cluster/Z-ORDER by `page_id`/`content_id` for the top-N queries. Gold tables are small
enough to serve from the warehouse/BI layer directly. Ingestion can be hourly micro-batch or
streaming — **the model is identical either way**; say this sentence, it neutralizes the
streaming-gap question.

**CTR — definition first, then calculation** (they grade the definition). "CTR = clicks ÷
impressions, but the definition is the design decision:
- An **impression** = tile actually rendered in viewport (visibility threshold), not 'page
  loaded' — off-screen rows would otherwise drown the denominator.
- **Deduplicate** both sides per session (unique user-session-tile), or state you're using
  raw counts and why.
- Compute at tile grain, roll up to row and page."

```sql
SELECT page_id, row_position, content_id,
       SUM(CASE WHEN action_type = 'click' THEN 1 ELSE 0 END)
         / NULLIF(SUM(CASE WHEN action_type = 'impression' THEN 1 ELSE 0 END), 0) AS ctr
FROM fct_ui_interaction
WHERE event_date BETWEEN :start AND :end
GROUP BY page_id, row_position, content_id;
```

Bonus point: **position bias** — row 1 always out-CTRs row 8; compare within position, or
normalize, before declaring content "better."

**The three business questions:**

1. **Pages driving app launches**: launch events carry `referrer_page_id` (or attribute via
   last page in session before launch, LAG over sessionized events). Aggregate launches by
   source page → `agg_page_daily.launches`.
2. **Row CTR**: the CTR query above, grouped by `page_id, row_position` — this is exactly why
   row/col coordinates must be in the raw log.
3. **Navigation flow**: from sessionized events, `LAG(page_id) OVER (PARTITION BY session_id
   ORDER BY event_ts)` → build `fct_page_transition` (from_page, to_page, sessions, count) →
   Sankey/funnel views. Precompute daily; never window over raw history at query time.

**Session management:**

- `session_id` assigned client-side at app start, plus server-side recomputation with a
  **30-min inactivity timeout** (and hard cut on app close / device sleep) as the defensive
  layer against client bugs.
- Sessionization job = the one genuinely stateful transform: window events per device,
  gap > 30 min ⇒ new session. In batch: `LAG` + cumulative sum over gaps. Say the batch
  version confidently; mention it's the same logic as a session window in streaming.
- Output feeds `fct_session` → time-on-device, engagement, funnel entry points.

Rehearse the above as the canonical answer for a 100M-user streaming platform. The sections
below are only the **deltas** — what changes if the interviewer names a different streaming
company.

## Netflix

- **Licensing windows per region** — content isn't globally available; add
  `dim_content_region_availability` as a bridge table with `valid_from`/`valid_to` per
  (content_id, region). This is the same many-to-many-with-time-validity pattern as
  [02 §4](../02_data_modeling.md#4-bridge-tables--many-to-many-with-time-validity).
- **Ad-tier is new** — `fct_ad_event` only applies to ad-tier subscribers; most of the
  history has none. Say this if asked about ad revenue modeling — don't assume every playback
  session has an ad opportunity.
- Recommendation/personalization events (row shown, row scrolled, "why this row") are the
  same shape as the baseline's `fct_ui_interaction` — content-tile impressions/clicks, not a
  new fact type.

## YouTube

- **User-generated, not licensed** — add `dim_creator` (channel owner), and content ownership
  matters for monetization facts (`fct_ad_revenue_share` — creator payout, different grain
  from viewer-side `fct_ad_event`).
- **Watch-time is the primary metric**, not completion — YouTube's ranking/monetization is
  built on watch-time, so `fct_playback_session.watch_duration` is the star measure, not a
  secondary one like in the baseline.
- Shorts vs long-form are different session shapes (Shorts = high-frequency, short sessions,
  swipe-driven — closer to a feed/social engagement fact than a playback fact). If asked to
  model both, say you'd keep them in the same `fct_playback_session` grain but expect very
  different distributions, not a different table.

## JioStar (Hotstar/JioCinema merger) — live sports + on-demand

- **Live streaming needs a different grain for the "how many people are watching right now"
  question** — that's `concurrent_viewers_by_second`, a near-real-time streaming aggregation
  (windowed count of active sessions), not a per-user event fact you'd query after the fact.
  Say this distinction explicitly: batch facts answer "what happened," this answers "what's
  happening," and it's computed differently (streaming aggregation, not a GROUP BY on
  `fct_playback_session`).
- **Cricket-scale spikes** — the physical layer needs to handle order-of-magnitude ingest
  spikes during a match. Mention autoscaling ingestion and partitioning by `event_date` +
  `stream_id` (not just date) so one live event's hot partition doesn't dominate the whole
  day's file.

## The one line that covers all of them

"The model is the same — event-grain facts split by business process, star schema, partition
by date, aggregates in gold. What changes per platform is which measures matter (watch-time
vs CTR vs concurrency) and which dimensions need time-validity (licensing windows, creator
payouts)." Say this if asked to compare two platforms back to back — it shows you're not
re-deriving the model from scratch each time.
