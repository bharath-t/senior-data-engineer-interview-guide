"""
A local fake API for the API-ingestion drills. No network needed.
Import the functions you need; they behave like a real flaky, paginated,
rate-limited HTTP service.
"""
import time
import random

# ──────────────────────────────────────────────────────────────────────────
# PA1 — cursor-based pagination
# ──────────────────────────────────────────────────────────────────────────
# There are 23 users total, served in pages of 10. A page response looks like:
#   {"items": [...], "next_cursor": "<token>" or None}
# Pass next_cursor back to get the following page. Start with cursor=None.
_USERS = [{"id": i, "name": f"user_{i}"} for i in range(1, 24)]   # 23 users

def fetch_page(cursor=None, page_size=10):
    """Return one page of users. cursor=None means 'first page'.
    Response: {"items": [...], "next_cursor": str|None}."""
    start = 0 if cursor is None else int(cursor)
    chunk = _USERS[start:start + page_size]
    next_start = start + page_size
    next_cursor = str(next_start) if next_start < len(_USERS) else None
    return {"items": chunk, "next_cursor": next_cursor}


# ──────────────────────────────────────────────────────────────────────────
# PA2 — flaky endpoint for retry-with-backoff
# ──────────────────────────────────────────────────────────────────────────
class TransientError(Exception):
    """A retryable server hiccup (think HTTP 503 / connection reset)."""

class NotFoundError(Exception):
    """A permanent client error (think HTTP 404) — must NOT be retried."""

_attempts = {}   # per-item call counter, so flakiness is deterministic

def flaky_fetch(item_id, fail_times=2):
    """Fails with TransientError the first `fail_times` calls for a given
    item_id, then succeeds on the next call. Deterministic (no randomness),
    so retry behavior is testable.

    item_id == "missing" always raises NotFoundError (permanent — don't retry).
    """
    if item_id == "missing":
        raise NotFoundError(f"{item_id} does not exist")

    _attempts[item_id] = _attempts.get(item_id, 0) + 1
    n = _attempts[item_id]
    if n <= fail_times:
        raise TransientError(f"{item_id}: transient failure on attempt {n}")
    return {"id": item_id, "data": f"payload for {item_id}", "succeeded_on_attempt": n}

def reset_attempts():
    """Clear the flaky counter between test runs."""
    _attempts.clear()


# ──────────────────────────────────────────────────────────────────────────
# PA3 — endpoint that records call timing, for rate-limit drills
# ──────────────────────────────────────────────────────────────────────────
_call_times = []   # monotonic timestamp of every call

def record_call(item_id):
    """A 'send one request' stub. Returns instantly but records WHEN it was
    called, so a test can check you never exceeded N calls/second."""
    _call_times.append(time.monotonic())
    return {"id": item_id, "ok": True}

def max_calls_in_window(window=1.0):
    """Grading helper: max number of calls that landed in ANY sliding
    `window`-second span. If you throttled to N/sec correctly, this is <= N."""
    ts = sorted(_call_times)
    best = 0
    j = 0
    for i in range(len(ts)):
        while ts[i] - ts[j] >= window:
            j += 1
        best = max(best, i - j + 1)
    return best

def reset_calls():
    """Clear the call-time log between test runs."""
    _call_times.clear()
