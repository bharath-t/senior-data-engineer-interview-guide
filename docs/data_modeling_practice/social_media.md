# Data Modeling Practice — Social Media (Instagram, Facebook)

Quick-drill format: scope → clarify → who/what/when/where → facts (grain first) → dims → gotcha.
Companion to [02 — Data Modeling](../02_data_modeling.md).

## 1. Scope

This domain is the biggest surface of all five — **scope aggressively before drawing
anything.** Default: **content (posts/reels/stories) + engagement (likes/comments/shares/
saves) + social graph (follow/friend)**. Explicitly exclude **direct messaging** unless asked
— DMs are a different system (chat-message event model, not a dimensional-warehouse fact) and
naming that exclusion out loud is itself a signal you're scoping like a senior engineer.

## 2. Clarifying questions

- Content types in scope: posts, reels/short-video, stories (24hr ephemeral), or all three?
  Stories need a TTL-aware retention/partitioning note, not a different model shape.
- Facebook only: are Pages/Groups in scope (content authored by a non-person entity)?
- Do we need real-time trending/virality detection, or is next-day batch analytics enough?
- Is the social graph directed (Instagram follow) or undirected (Facebook friend, mutual)?
  Changes how you model and query the edge.

## 3. Who / what / when / where

| | |
|---|---|
| Who | user (author), viewer/actor |
| What | post_created, like, comment, share, save, follow, story_view |
| When | created_at, action_at |
| Where | surface (feed/reels/stories/explore), client device |

## 4. Facts — grain first

- **`fct_post`** — grain: one row per post/reel/story at creation time. **No engagement
  counts stored here** — see gotcha.
- **`fct_engagement`** — grain: one row per engagement event (like/comment/share/save) per
  post per user. This is the volume-heavy fact at Instagram scale (billions/day) — partition
  by `event_date`, this is where the CTR/engagement-rate metrics get computed from.
- **`fct_follow_graph`** — grain: one row per follow edge, with `valid_from`/`valid_to`.
  Unfollow = close the interval (`valid_to = now()`), never delete the row — you need it for
  "follower count over time" and churn analysis. Same many-to-many-with-time-validity pattern
  as [02 §4](../02_data_modeling.md#4-bridge-tables--many-to-many-with-time-validity).
- **`fct_story_view`** (if stories in scope) — grain: one row per story view. 24hr TTL affects
  retention/partitioning cost, not the modeling shape — say this explicitly if asked "how do
  you handle ephemeral content," it's a common trap question.

## 5. Dimensions

`dim_user` (SCD2 — username/bio/privacy-setting changes matter for historical joins: "who
could see this post when it was posted" needs the privacy setting as-of that time),
`dim_post` (mostly static after creation), `dim_hashtag`/`dim_location` (bridge table, posts
↔ hashtags is many-to-many).

Facebook-only: `dim_author` needs a **type discriminator** — author can be a user, a Page, or
a Group, and Pages/Groups are queried and reported on differently (e.g. Page insights vs
personal profile). Reactions add a `reaction_type` dimension on `fct_engagement` (like/love/
haha/wow/sad/angry) instead of Instagram's binary like.

## 6. Cardinality

user 1 : N posts · post 1 : N engagements · user 1 : N follow edges (as follower and as
followee — two roles on the same table) · post 1 : N hashtags (bridge).

## 7. The gotcha to say unprompted

**Engagement counts are a derived aggregate, not a stored counter on the post row.** The
app's OLTP layer *does* maintain a live `like_count` on the post for display speed — that's
correct for the product. But in the **analytical model**, `fct_engagement` is the source of
truth, and any "like count" the warehouse reports is a gold-layer rollup computed from it, not
a column copied from the OLTP row. Conflating the two is the classic OLTP-vs-OLAP shape
mistake ([02 §1](../02_data_modeling.md#1-modeling-paradigms--oltp-vs-olap)) — say this
distinction unprompted if the question is phrased as "how do you track likes on a post."

## 8. One query to have ready

Engagement rate by post type, last 7 days:

```sql
SELECT p.post_type,
       COUNT(DISTINCT e.event_id)::float / COUNT(DISTINCT p.post_id) AS engagements_per_post
FROM fct_post p
LEFT JOIN fct_engagement e
  ON e.post_id = p.post_id AND e.event_date >= current_date - 7
WHERE p.created_at >= current_date - 7
GROUP BY p.post_type;
```
