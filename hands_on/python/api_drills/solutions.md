# API Ingestion Drills — solutions & lessons

Live drill loop: plain prompt → he writes it → run against `fake_api.py` → grade.

---

## PA1 · Paginate a cursor-based endpoint   *(T1 · medium)*

**Task:** walk `fetch_page(cursor, page_size)` (returns `{"items": [...], "next_cursor": str|None}`)
and produce all 23 users. `cursor=None` = first page; stop when `next_cursor is None`.

**His attempt (verbatim):**
```python
res = []
next_cursor = None
resp = fetch_page(page_size=10)
res.append(resp['items'])
next_cursor = resp['next_cursor']

while next_token:                      # BUG
        resp = fetch_page(cursor=next_cursor, page_size=10)
        res.append(resp['items'])      # BUG
        next_cursor = resp['next_cursor']
# loop through each item in res
```

**Bugs found (run live):**
1. `while next_token:` → `NameError` — variable is `next_cursor`. The loop never ran. (typo)
2. `res.append(resp['items'])` appends the whole page list → `[[...],[...],[...]]`, not a flat
   list of 23. Needs `res.extend(...)`. (the recurring "correct collection op" slip — cf. SQL COUNT)
3. Structural: prompt asked for a generator `fetch_all_users()` that yields; he wrote an
   accumulating script and duplicated the first-page fetch outside the loop.

**His logic, 2 fixes applied → correct:** 23 users, first=user_1, last=user_23.

**Refined reference (`pa1_pagination.py`):** single-loop generator; `cursor=None` handles page 1
so no duplicated fetch; `yield from resp["items"]` streams without materializing.
```python
def fetch_all_users(page_size=10):
    cursor = None
    while True:
        resp = fetch_page(cursor=cursor, page_size=page_size)
        yield from resp["items"]
        cursor = resp["next_cursor"]
        if cursor is None:
            break
```

**Why generator > list:** memory — streams one page at a time (this stands in for 10M rows /
100k pages); composes into `for u in fetch_all_users(): load_to_db(u)` with no full list.

**Verdict:** ~7/10 first draft. Pagination/cursor hand-off correct on first try (the hard part).
Points lost to the recurring pattern: logic right, mechanical step slips (`append` vs `extend`,
name typo). Gap-closer: 10-sec self-review before "done".

---

## PA2 · Retry with exponential backoff   *(T1 · medium)*

**Task:** `fetch_with_retry(item_id, max_attempts=5)` over `flaky_fetch` — retry `TransientError`
with exponential backoff, propagate `NotFoundError` immediately, re-raise last `TransientError`
after exhausting attempts.

**His attempt (verbatim):**
```python
def fetch_with_retry(item_id, max_attempts=5):
    attempt = 1
    exception = None
    while True:
        if attempt == max_attempt+1:           # BUG: typo -> NameError
            raise exception
        try:
            return flaky_fetch(item_id)
        except NotFoundError:
            raise NotFoundError                 # BUG: bare class -> loses original message
        except TransientError:
            attempt +=1
            exception = TransientError          # BUG: stores CLASS not instance
```

**Bugs found (run live):**
1. `max_attempt+1` typo → instant `NameError` (recurring mechanical-slip pattern, cf. PA1 `next_token`).
2. `exception = TransientError` stores the **class** → exhaustion re-raises `TransientError: ''`
   (empty). Want `except TransientError as e: last_exc = e`.
3. `raise NotFoundError` re-raises a fresh bare exception → drops original `"missing does not
   exist"` msg (Test 2 showed `NotFoundError:` empty). Use bare `raise` to re-propagate caught obj.
4. **Missed reading the spec** — no backoff at all (`time.sleep` absent). He flagged this himself
   (skim-miss, not a logic gap), so re-graded without it.

**Control flow was correct:** retried to success on attempt 3, propagated NotFoundError, gave up
after max. The hard part (3-branch retry skeleton) was right.

**Refined reference — bounded `for` loop (counter can't slip):**
```python
import time
def fetch_with_retry(item_id, max_attempts=5):
    for attempt in range(max_attempts):
        try:
            return flaky_fetch(item_id)
        except NotFoundError:
            raise                               # permanent — keep original
        except TransientError as e:
            last_exc = e                        # capture the INSTANCE
            if attempt == max_attempts - 1:
                raise                           # last try — give up, don't sleep
            time.sleep(2 ** attempt)            # 1,2,4,8s ; +jitter in prod
    raise last_exc
```

**Verdict:** ~7/10 (excluding the skimmed-over backoff; ~5/10 with it). Retry skeleton solid;
docked for two class-vs-instance re-raise bugs (caller loses the real error) + the typo.
**Recurring gap reinforced:** read the full prompt before coding; self-review variable names.
