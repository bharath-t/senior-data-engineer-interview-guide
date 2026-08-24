# Python Practice Drills — Questions

Attempt **cold** before peeking at `practice_solutions.md`. Write each, run it, then compare.
Python 3.11. Same loop as the SQL drills: write → run → grade.

Sequence: **basics → multiprocessing/threading → API.**

---

## Basics

### PB1 · Group-by aggregation   *(easy)*
Given a list of order dicts, write `country_revenue(orders)` returning a dict mapping each
**country** → total **`completed`** amount, ordered by total **descending**.
```python
orders = [
    {"id":1,"user":"arjun","country":"IN","amount":1200.0,"status":"completed"},
    {"id":2,"user":"priya","country":"IN","amount":4500.0,"status":"completed"},
    {"id":3,"user":"deepa","country":"SG","amount":9000.0,"status":"cancelled"},
    {"id":4,"user":"arjun","country":"IN","amount":800.0, "status":"completed"},
    {"id":5,"user":"chen", "country":"SG","amount":3000.0,"status":"completed"},
    {"id":6,"user":"priya","country":"IN","amount":2000.0,"status":"returned"},
    {"id":7,"user":"chen", "country":"SG","amount":1500.0,"status":"completed"},
]
# country_revenue(orders) == {"IN": 6500.0, "SG": 4500.0}
```

### PB2 · Lazy batching generator   *(medium)*
Write a **generator** `batched(iterable, n)` yielding successive lists of up to `n` elements.
Must work on **any** iterable (including an infinite generator) and be **lazy** (not materialize
the whole input).
```python
list(batched(range(7), 3)) == [[0,1,2],[3,4,5],[6]]
```

### PB3 · Retry decorator   *(medium-hard)*
Write a decorator `retry(times, exceptions)` that retries the decorated function up to `times`
total attempts if it raises one of `exceptions`. On final failure, re-raise the original.
Exceptions NOT in `exceptions` propagate immediately (no retry).
```python
@retry(times=3, exceptions=(ValueError,))
def flaky(): ...
```

### PB4 · Timing context manager   *(medium)*
Write a context manager `timed(label)` that prints `"<label>: <seconds> s"` for the `with` block.
Must print the timing **even if the block raises**, and the exception must still **propagate**.
```python
with timed("load"):
    do_work()
```

---

## Multiprocessing / Threading   *(queued)*
- PT1 · GIL demo — show CPU-bound threads give NO speedup; processes do.
- PT2 · Pick the right pool — given an I/O-bound vs CPU-bound task, choose Thread vs Process pool and justify.
- PT3 · Parallel file parse (CPU-bound) with ProcessPoolExecutor; picklability constraints.
- PT4 · asyncio fan-out with a semaphore to bound concurrency.

## API   *(queued)*
- PA1 · Paginate a cursor-based endpoint into one list (lazy generator).
- PA2 · Retry-with-backoff around a flaky HTTP call (reuse PB3).
- PA3 · Rate-limit N requests/sec.
- PA4 · Async fan-out fetch with bounded concurrency.
