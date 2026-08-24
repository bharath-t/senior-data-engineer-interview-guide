# 19 — Product & Analytical Sense for Data Engineers

> ## ⚠️ Company-specific doc — mostly for Meta & Netflix
>
> **This doc is a different genre from the technical fundamentals (02/03/06/10/12).** It covers product/analyst-flavored reasoning — metrics, metric-drop RCA, A/B testing, QoE — *not* data engineering craft. It is **not** architect-level; it's a sideways move into product sense.
>
> - **Meta / Netflix loop** → **drill this**, product sense is a *graded* DE round. Rehearse §1 and §2 out loud.
> - **Amazon (L5/L6) loop** → **low priority — skim §2 only.** Amazon DE is technical + LP-driven ([02](02_data_modeling.md)/[03](03_advanced_sql.md)/[07](07_spark_internals.md)/[17](17_de_system_design_framework.md)/[20](20_behavioral_star.md)); §2 metric-drop RCA is really pipeline debugging in disguise and can surface anywhere. Skip §1/§4/§5.
>
> If this doc "feels off" next to the fundamentals, that's expected — it's a company-conditional add-on, not core.

**How to use this doc:** This closes the biggest gap the company research surfaced — the **product / analytical-sense** signal that Meta DE grades as a first-class round and that Netflix tests through stakeholder/metric reasoning. It's *not* analytics-engineer fluff: senior DEs are expected to know **why** the data exists, **what decision it drives**, how to **define a metric**, and how to **diagnose a metric drop** (often a data/pipeline issue in disguise). Rehearse §1 and §2 out loud — they're the two things you'll actually be asked to *perform*.

> Pairs with [02 Data Modeling](02_data_modeling.md) (the schema behind the metrics) and [17 DE System Design](17_de_system_design_framework.md) (the pipeline that produces them). Companies: **Meta** (graded round), **Netflix** (stakeholder + QoE + experimentation).

---

## Table of Contents
1. [Defining a Metric](#1-defining-a-metric)
2. [Metric-Drop Root-Cause Analysis](#2-metric-drop-root-cause-analysis)
3. [Designing the Data Behind a Product](#3-designing-the-data-behind-a-product)
4. [Experimentation / A-B Testing for DEs](#4-experimentation--a-b-testing-for-des)
5. [QoE / Streaming Metrics (Netflix-style)](#5-qoe--streaming-metrics-netflix-style)
6. [Interview Cheat Lines](#6-interview-cheat-lines)

---

## 1. Defining a Metric

The classic prompt: *"How would you measure the success of Instagram Reels / a new checkout flow / Netflix downloads?"* They're testing whether you turn a vague goal into **concrete, defensible, query-able** metrics.

**The framework (say it in this order):**
1. **Clarify the product goal** — what is this feature *for*? (engagement? retention? revenue? cost reduction?) Don't pick a metric before you know the goal.
2. **Identify the key user action(s)** the feature drives.
3. **Propose a primary success metric** — the one number that moves if the feature works.
4. **Add guardrail metrics** — things that must *not* get worse (you can win your metric and harm the product).
5. **Add a counter-metric** — the thing your primary metric could cannibalize.
6. **Define each metric precisely** — exact numerator/denominator, time window, dedup rule, population. "Success" with no definition is a fail.

**Metric taxonomy to name:**

| Type | Question it answers | Example (Reels) |
|---|---|---|
| **Goal / success (North Star)** | Is the feature working? | Daily Reels watch-time per DAU |
| **Guardrail** | Are we breaking something else? | Overall app session length, crash rate |
| **Counter-metric** | Are we cannibalizing? | Feed (non-Reels) engagement |
| **Driver / input** | What moves the goal? | Reels created, % users who see ≥1 Reel |
| **Quality** | Is it good, not just high? | Skip rate, completion rate |

**Precision example — "DAU":** *daily active = a distinct user with ≥1 qualifying event in the calendar day, in the user's local timezone, deduped on user_id, bots excluded.* That sentence is the senior signal — vague "active users" is not.

> **DE angle:** every metric you propose implies an **event to log** and a **table grain** to store it. Tie your metric back to "I'd log a `reels_view` event with `(user_id, reel_id, watch_ms, ts)` and compute this off a daily session fact." That's the bridge from product sense to your actual job.

---

## 2. Metric-Drop Root-Cause Analysis

The signature Meta/Netflix prompt: *"An Instagram metric dropped 8% overnight — walk me through what you do."* This is **half product reasoning, half data-engineering** — and very often the cause is a **data/pipeline artifact**, which is exactly where a DE shines.

**The RCA framework (drive it in this order):**

1. **Is the drop real, or a data artifact?** *(DE checks first — this is your edge.)*
   - Logging/SDK change, app release that renamed/dropped an event, schema drift, a broken/late pipeline, a dedup bug, a timezone/date-boundary error, double-counting, a backfill that hasn't run. Check row counts, freshness, and the event volume of the *source*, not just the metric.
2. **Scope it.** When did it start (sudden vs gradual)? How big? Which exact metric/definition?
3. **Segment by dimension** — the workhorse step. Break the metric down by **platform (iOS/Android/web), app version, country/region, new vs existing users, cohort, device**. A drop isolated to "Android v12.3" screams a release bug; a drop in one country screams an outage/holiday/regulation.
4. **Funnel decomposition.** If it's a conversion metric, find *which step* dropped (impression → click → start → complete). The drop lives in one step.
5. **Internal vs external causes.**
   - *Internal:* a release, an experiment ramp, a pricing/UX change, an infra outage, a data-pipeline failure.
   - *External:* seasonality/holiday, a competitor, a news event, a platform (App Store) change.
6. **Form a hypothesis, then confirm with data** — don't stop at a plausible story; validate it (e.g., correlate the drop timing with the release/experiment timeline).

> **The trap they're testing:** jumping straight to "users don't like the feature." A senior DE **rules out the data/logging artifact first** (most overnight drops are instrumentation, not behavior), then segments. Segment-first beats theorize-first.

**Worked mini-example:** *Daily active streamers dropped 5% in one country.* → Check: is the country's ingestion pipeline late/partial? (freshness) → Is a new app version dropping the `PLAY_START` event? (segment by version) → Funnel: did `app_open` hold but `PLAY_START` fall? → If app_open is flat and PLAY_START fell only on the new version → **it's a logging regression, not a behavior change.**

---

## 3. Designing the Data Behind a Product

Prompt form: *"Design the data for a ride-sharing app / a notifications system / Reels."* You translate a product into **events → tables → metrics**.

1. **Clarify the product & the questions it must answer** (what decisions/metrics does the business need?).
2. **Event taxonomy / logging design** — what events to emit, their schema, and *when* they fire. Name the events (`request_ride`, `driver_assigned`, `trip_start`, `trip_end`, `cancel`). Decide client-side vs server-side logging (server-side is more reliable).
3. **Fact & dimension model** — grain per fact, conformed dims (see [02](02_data_modeling.md)). E.g., `fact_trip` (one row per completed trip) + `dim_rider`/`dim_driver` (SCD2).
4. **Metric layer** — define the headline metrics off that model (completion rate, ETA accuracy, surge revenue).
5. **Quality & freshness** — how you'd guarantee the events are complete and timely (ties to [18 Data Architecture & Platform](18_data_architecture_platform.md)).

The skill: **start from the decision, work back to the event.** Junior answers list tables; senior answers justify each event by the metric/decision it enables.

---

## 4. Experimentation / A-B Testing for DEs

Senior DEs at Meta/Netflix build and own **experiment data**. You won't run the stats, but you must model and pipe the data correctly.

**Core concepts to speak to:**
- **Assignment vs exposure** — *assignment* = which variant a unit is bucketed into; *exposure* = the unit actually saw the treatment. Log **both**; analyze on exposure. The **assignment/exposure log** is the central data artifact (`unit_id, experiment_id, variant, assigned_ts, exposed_ts`).
- **Unit of randomization** — user vs session vs device vs cluster; must be stable and match the analysis grain.
- **Metric computation** — join exposure logs to outcome events at the right grain; primary metric + **guardrail metrics**.
- **Sample Ratio Mismatch (SRM)** — if the observed split isn't the intended 50/50, the experiment data is broken (often an assignment-logging or filtering bug) — a DE red flag.
- **Network interference (Meta-distinctive)** — in a social graph, control and treatment aren't independent (your treated friend affects you). Requires cluster/graph-based randomization; know that naive user-level randomization is biased here.
- **Novelty & primacy effects** — early metric movement may not persist; long-running holdouts.

> **DE's job:** reliable assignment/exposure logging, deduped and joined to outcomes at correct grain, with SRM checks — feeding the data scientists' analysis. Frame it that way.

---

## 5. QoE / Streaming Metrics (Netflix-style)

For streaming/media products, **Quality of Experience (QoE)** metrics are first-class data entities, measured **per playback session**. Know them as things you model and alert on:

| Metric | What it captures |
|---|---|
| **Play delay / time-to-first-frame** | How long until video starts |
| **Rebuffering rate** | % of play time spent buffering (the spinner) — the headline QoE killer |
| **Playback errors** | Failed starts / mid-stream errors |
| **User-initiated aborts** | Gave up before/while playing |
| **Average bitrate** | Delivered quality |
| **VMAF** | Netflix's perceptual video-quality score |

**Modeling them:** grain = one row per playback session (`member_id, session_id, title_id, device`) with QoE measures; partition by date; dedup retried events. **Alerting:** detect "CDN X is rebuffering for region Y" within *seconds* (the low-latency QoE pipeline) vs daily QoE rollups for analytics — the same near-real-time tension as the Amazon clickstream prompt.

---

## 6. Interview Cheat Lines

- "Before I pick a metric — what's the **goal** of this feature? Then I'll give a primary success metric plus guardrails and a counter-metric."
- "Let me **define it precisely**: numerator, denominator, time window, dedup, population." *(never leave a metric undefined)*
- "For the drop, first I **rule out a data/logging artifact** — schema drift, late pipeline, dedup, a release that dropped the event — *then* I **segment** by platform/version/region/cohort before theorizing about behavior."
- "I'd log **both assignment and exposure**, analyze on exposure, and check **SRM** — a skewed split usually means the experiment data is broken, not that treatment failed."
- "On a social graph, user-level randomization has **network interference** — I'd flag that the experiment needs cluster randomization."
- "QoE lives at **playback-session grain** — rebuffer rate, play delay, VMAF — with a seconds-latency alerting path separate from the daily rollup."
