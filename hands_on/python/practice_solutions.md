# Python Practice Drills — Solutions Log

My attempts + refined versions + lessons. Run with `python3`. (Drills were executed live;
this file is the persisted record.)

---

## PB1 · Group-by aggregation

### My attempt (logic correct, missing the sort)
```python
def country_revenue(orders):
    res = {}
    for x in orders:
        if x['status'] == 'completed':
            if x['country'] in res:
                res[x['country']] += x['amount']
            else:
                res[x['country']] = x['amount']
    return res
```
Bug: relied on **dict insertion order**, which only *looked* sorted on the sample. A reshuffled
input `[{SG,5000,completed},{IN,6000,completed}]` returned `{'SG':5000,'IN':6000}` — NOT descending.
Same "correct by luck" theme as the SQL leap-year bug.

### Refined (defaultdict + explicit sort)
```python
from collections import defaultdict

def country_revenue(orders):
    res = defaultdict(float)                        # missing key -> 0.0, no KeyError
    for x in orders:
        if x["status"] == "completed":
            res[x["country"]] += x["amount"]        # no membership check needed
    return dict(sorted(res.items(), key=lambda kv: kv[1], reverse=True))
```
**Lessons:** (1) Python dicts preserve **insertion** order, never value order — sort explicitly.
(2) `defaultdict(float)` kills the `if key in d / else` boilerplate. (3) caveat: defaultdict
*creates* keys on read.

---

## PB2 · Lazy batching generator

### My attempts (two bugs: not a generator; counter placement)
First version returned singletons `[[0],[1],...]` — counter reset in wrong branch, and `return res`
(not lazy). Second version fixed the batching logic but still `return res` (still not a generator —
would hang on an infinite iterable).

### Correct (lazy generator)
```python
def batched(iterable, n):
    batch = []
    for val in iterable:
        batch.append(val)
        if len(batch) == n:        # current batch full -> emit
            yield batch
            batch = []             # rebind, NOT batch.clear()
    if batch:                      # final partial batch
        yield batch
```
Proof of laziness: `list(islice(batched(itertools.count(), 4), 3))` returns the first 3 batches of
an **infinite** stream without hanging.

**Lessons:** (1) "generator" in a prompt = **`yield`**, not `return list`. (2) Let `len(batch)` be the
counter — a manual counter alongside the list = two sources of truth that drift. (3) Don't drop the
**trailing partial batch** (`if batch:`). (4) `batch = []` not `.clear()` (clearing mutates the list
you already yielded). (5) On Python 3.12+, use stdlib `itertools.batched`.

---

## PB3 · Retry decorator

### Decorator (3 layers; closure carries config)
```python
import functools

def retry(times, exceptions):
    def decorator(func):
        @functools.wraps(func)                  # preserve __name__/__doc__
        def wrapper(*args, **kwargs):
            for attempt in range(1, times + 1):
                try:
                    return func(*args, **kwargs)
                except exceptions as e:         # tuple of types -> only these caught
                    if attempt == times:
                        raise                   # bare raise -> re-raise original w/ traceback
        return wrapper
    return decorator
```

### Plain-helper alternative (same logic, no decorator)
```python
def retry_call(func, times, exceptions, *args, **kwargs):
    for attempt in range(1, times + 1):
        try:
            return func(*args, **kwargs)
        except exceptions as e:
            if attempt == times:
                raise
# usage: retry_call(flaky, 3, (ValueError,))
```

**Lessons:** (1) An args-decorator is **3 nested functions**: `retry`(config) → `decorator`(func) →
`wrapper`(call). (2) `except <tuple>` does the "is it retryable?" filtering for free — non-listed
exceptions propagate immediately. (3) **bare `raise`** preserves the traceback. (4) `@functools.wraps`
keeps the wrapped function introspectable — interviewers look for it. (5) Decorator vs helper = same
loop; decorator binds the function **once at definition** (declarative, every call site protected),
helper passes it **per call** (explicit, one-off). (6) Production: add exponential backoff /
`time.sleep(base * 2**(attempt-1))`, or use `tenacity`.

---

## PB4 · Timing context manager

### Class-based
```python
import time

class timed:
    def __init__(self, label):
        self.label = label
    def __enter__(self):
        self.start = time.perf_counter()
        return self
    def __exit__(self, exc_type, exc_val, exc_tb):
        print(f"{self.label}: {time.perf_counter() - self.start:.4f} s")
        return False        # False/None -> exception PROPAGATES; True would SUPPRESS it
```

### @contextmanager
```python
import time
from contextlib import contextmanager

@contextmanager
def timed(label):
    start = time.perf_counter()
    try:
        yield                                   # the with-block runs here
    finally:                                    # runs on success AND on exception
        print(f"{label}: {time.perf_counter() - start:.4f} s")
    # no `except` -> exception re-propagates after finally
```

**Lessons:** (1) `__exit__` always runs (like a finally) and gets `(exc_type, exc_val, exc_tb)` —
`None`x3 on clean exit. (2) `__exit__` **return value controls suppression**: truthy = swallow the
exception (silent-bug risk), falsy/None = propagate. (3) `@contextmanager` needs **`try/finally`**
around `yield` to run teardown on error; writing `print` *after* `yield` with no try/finally SKIPS it
on exception. (4) `except: pass` in the CM == `return True` in the class == swallowing. (5) Default to
`@contextmanager`; use a class for stateful/reusable resources or nuanced `__exit__` logic.
