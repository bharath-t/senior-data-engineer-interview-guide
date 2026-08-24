# 04 — Python for Data Engineers

**How to use this doc:** Read each section, run the matching script in `hands_on/python/`, then re-read the section. This doc is a **reference** — it intentionally covers more than a senior/lead DE interview tests. Use the **Focus Tiers** below to decide where to actually spend prep time vs. what's here only for completeness.

### Focus Tiers — where to spend prep time

For a **pure senior/lead Data Engineer** loop, not every topic carries equal weight. Drill **Tier 1**, skim **Tier 2**, treat **Tier 3** as reference-only (look up if needed, don't study).

| Tier | Meaning | Sections |
|------|---------|----------|
| **T1 — Drill** | Genuinely shows up in DE loops | 2.1 Data Structures · 2.2 Comprehensions · 2.3 Generators/Iterators · **3 Making API Calls** (pagination, retries, rate-limiting) · **5 Concurrency / GIL / cores** |
| **T2 — Skim** | Know it exists; rarely deep-quizzed | 2.4 Context Managers · 2.5 Decorators · 2.6 Typing/Dataclasses · 2.7 Error Handling |
| **T3 — Reference only** | Architecture-awareness or tooling; do **not** spend prep time | 2.8 Virtualenv/Packaging · **4 API Types** (GraphQL/gRPC/SOAP/webhooks internals) |

> Rationale: 8+ yrs of pure-DE work rarely touches T3 in interviews — it's general-backend breadth, not DE coding signal. Each section below is tagged with its tier so you can navigate by priority. Section 1 (Keywords) and Section 6 (Q&A) span all tiers.

---

## Table of Contents

1. [Keywords — Quick Reference](#1-keywords--quick-reference)
2. [Python Basics for Data Engineers](#2-python-basics-for-data-engineers)
   - [2.1 Core Data Structures](#21-core-data-structures)
   - [2.2 Comprehensions](#22-comprehensions)
   - [2.3 Generators and Iterators](#23-generators-and-iterators)
   - [2.4 Context Managers](#24-context-managers)
   - [2.5 Decorators](#25-decorators)
   - [2.6 Typing and Dataclasses](#26-typing-and-dataclasses)
   - [2.7 Error Handling](#27-error-handling)
   - [2.8 Virtualenv and Packaging](#28-virtualenv-and-packaging)
3. [Making API Calls](#3-making-api-calls)
   - [3.1 GET, POST, and the Requests Basics](#31-get-post-and-the-requests-basics)
   - [3.2 Authentication](#32-authentication)
   - [3.3 Pagination](#33-pagination)
   - [3.4 Retries with Exponential Backoff](#34-retries-with-exponential-backoff)
   - [3.5 Rate Limiting](#35-rate-limiting)
   - [3.6 Streaming Large Responses](#36-streaming-large-responses)
   - [3.7 Async API Calls with httpx / aiohttp](#37-async-api-calls-with-httpx--aiohttp)
4. [API Types — When to Use Each](#4-api-types--when-to-use-each)
   - [4.1 REST](#41-rest)
   - [4.2 GraphQL](#42-graphql)
   - [4.3 gRPC](#43-grpc)
   - [4.4 SOAP](#44-soap)
   - [4.5 Webhooks](#45-webhooks)
   - [4.6 Comparison Table](#46-comparison-table)
5. [Concurrency, Parallelism, Cores, and Tasks](#5-concurrency-parallelism-cores-and-tasks)
   - [5.1 The GIL — What It Is and Why It Matters](#51-the-gil--what-it-is-and-why-it-matters)
   - [5.2 Threads vs Processes vs Asyncio — Decision Guide](#52-threads-vs-processes-vs-asyncio--decision-guide)
   - [5.3 ThreadPoolExecutor](#53-threadpoolexecutor)
   - [5.4 ProcessPoolExecutor](#54-processpoolexecutor)
   - [5.5 Asyncio — async/await and asyncio.gather](#55-asyncio--asyncawait-and-asynciogather)
   - [5.6 Cores vs Threads vs Tasks — Plain English](#56-cores-vs-threads-vs-tasks--plain-english)
   - [5.7 DE Example A — Parallel API Ingestion (I/O-bound)](#57-de-example-a--parallel-api-ingestion-io-bound)
   - [5.8 DE Example B — Parallel File Parsing (CPU-bound)](#58-de-example-b--parallel-file-parsing-cpu-bound)
   - [5.9 The Four Approaches Side by Side — One Runnable File](#59-the-four-approaches-side-by-side--one-runnable-file)
6. [Q&A — Deep Dives](#6-qa--deep-dives)
7. [DE Coding Problems — Common Loop Questions](#7-de-coding-problems--common-loop-questions)
   - [7.1 Flatten Arbitrarily Nested JSON](#71-flatten-arbitrarily-nested-json)
   - [7.2 Top-K Frequent Elements (heap + count-min sketch)](#72-top-k-frequent-elements-heap--count-min-sketch)
   - [7.3 Manual Join — Hash Join vs Sort-Merge](#73-manual-join--hash-join-vs-sort-merge)

---

## 1. Keywords — Quick Reference

| Term | One-line definition |
|---|---|
| **GIL** | Global Interpreter Lock — CPython mutex that allows only one thread to execute Python bytecode at a time |
| **Thread** | Lightweight OS execution unit sharing memory with siblings; GIL limits CPU-bound parallelism |
| **Process** | Separate OS execution unit with its own memory and GIL; true CPU parallelism across cores |
| **Coroutine** | A function that can pause at `await` and yield control back to the event loop |
| **Event loop** | asyncio's scheduler; runs one coroutine at a time, switches on every `await` |
| **asyncio.gather** | Schedules multiple coroutines concurrently on the event loop; returns when all complete |
| **Semaphore** | Concurrency cap — `asyncio.Semaphore(N)` limits N coroutines running at once |
| **ThreadPoolExecutor** | `concurrent.futures` pool that submits tasks to a thread pool; best for I/O-bound work |
| **ProcessPoolExecutor** | `concurrent.futures` pool that submits tasks to separate processes; best for CPU-bound work |
| **I/O-bound** | Work where most time is waiting (network, disk, DB) — threads/asyncio win |
| **CPU-bound** | Work where most time is computing (parsing, compression, math) — processes win |
| **Generator** | Function using `yield`; produces values lazily one at a time without loading all into memory |
| **Iterator** | Object implementing `__iter__` and `__next__`; drives a for loop one element at a time |
| **Context manager** | Object implementing `__enter__` / `__exit__`; ensures cleanup runs even on exception |
| **Decorator** | Callable that wraps a function to add behavior without modifying its body |
| **dataclass** | Class auto-generating `__init__`, `__repr__`, `__eq__` from annotated fields |
| **Retry** | `urllib3.util.retry.Retry` — mount on a `requests.HTTPAdapter` for automatic retry with backoff |
| **backoff_factor** | `urllib3` sleep multiplier: `backoff_factor × 2^(retry_n - 1)` seconds between retries |
| **Idempotent** | Operation that produces the same result regardless of how many times it is applied |
| **REST** | Stateless HTTP API; resources identified by URL; verbs: GET/POST/PUT/PATCH/DELETE |
| **GraphQL** | Single-endpoint query language; client specifies exactly which fields to return |
| **gRPC** | Google RPC framework; uses Protocol Buffers (binary) over HTTP/2; supports streaming |
| **Webhook** | Server pushes events to a client URL on occurrence — pull is reversed |
| **Bearer token** | HTTP auth header: `Authorization: Bearer <token>` |
| **Pagination cursor** | An opaque pointer returned by the server marking the position for the next page |

---

## 2. Python Basics for Data Engineers

> 🎯 **Mixed tiers** — 2.1–2.3 are **T1 (drill)**, 2.4–2.7 are **T2 (skim)**, 2.8 is **T3 (reference only)**. Each subsection is tagged below.

### 2.1 Core Data Structures
> 🎯 **T1 — Drill**

**When to use each:**

| Structure | Use when | DE example |
|---|---|---|
| `list` | Ordered, mutable sequence; duplicates allowed | Batch of rows before a bulk insert |
| `tuple` | Ordered, immutable; slightly faster than list | Fixed-schema record: `(date, user_id, amount)` |
| `dict` | Key→value lookup, O(1) average | Row keyed by primary key for dedup |
| `set` | Membership test, dedup, O(1) average | Seen IDs during incremental load |
| `collections.defaultdict` | dict that auto-initialises missing keys | Group-by accumulator without `setdefault` |
| `collections.Counter` | Count occurrences of hashable items | Profile distribution of a column |
| `collections.deque` | O(1) append/pop from both ends | Sliding-window buffer over a stream |

```python
from collections import defaultdict, Counter, deque

# defaultdict — no KeyError on first access
grouped = defaultdict(list)
rows = [("US", 100), ("UK", 200), ("US", 300)]
for country, amount in rows:
    grouped[country].append(amount)
# {"US": [100, 300], "UK": [200]}

# Counter — frequency table in one call
statuses = ["200", "200", "404", "500", "200", "404"]
counts = Counter(statuses)
print(counts.most_common(2))  # [('200', 3), ('404', 2)]

# deque — fixed-size sliding window (maxlen auto-evicts old entries)
window = deque(maxlen=3)
for value in range(6):
    window.append(value)
    print(list(window))  # grows to 3 then slides: [0,1,2] → [1,2,3] → ...
```

> **In interviews:** "For a group-by accumulator I use `defaultdict(list)` rather than checking `if key not in d`. For a frequency profile of a column I reach for `Counter` — it's one line and handles the zero-count case. For sliding-window anomaly detection over a stream I use `deque(maxlen=N)` because appending past `maxlen` auto-evicts without me managing the index."

---

### 2.2 Comprehensions
> 🎯 **T1 — Drill**

```python
# List comprehension — build a filtered list in one expression
raw = [{"id": 1, "val": None}, {"id": 2, "val": 42}, {"id": 3, "val": 0}]
clean = [r["val"] for r in raw if r["val"] is not None]  # [42, 0]

# Dict comprehension — remap keys for a schema rename
rename_map = {"usr_id": "user_id", "amt": "amount", "ts": "event_time"}
row = {"usr_id": 7, "amt": 99.5, "ts": "2024-01-15"}
renamed = {rename_map.get(k, k): v for k, v in row.items()}
# {"user_id": 7, "amount": 99.5, "event_time": "2024-01-15"}

# Set comprehension — unique values fast
seen_ids = {r["id"] for r in raw}  # {1, 2, 3}

# Generator expression — lazy; does NOT build a list in memory
total = sum(r["val"] for r in raw if r["val"] is not None)
```

> **In interviews:** "I prefer comprehensions over `map`/`filter` for readability. For large datasets I use a generator expression instead of a list comprehension — the parentheses version — so I don't materialise the whole sequence before consuming it."

---

### 2.3 Generators and Iterators
> 🎯 **T1 — Drill**

A generator is a function that `yield`s values one at a time. It is lazy: it computes the next value only when asked. This is critical for large data — a generator reading a 10 GB file uses O(1) memory, not O(n).

```python
# Generator function — reads a large CSV without loading it all into memory
def read_large_csv(path: str, batch_size: int = 1000):
    """Yields batches of rows from a large CSV."""
    import csv
    batch = []
    with open(path) as f:
        reader = csv.DictReader(f)
        for row in reader:
            batch.append(row)
            if len(batch) == batch_size:
                yield batch
                batch = []
    if batch:
        yield batch  # last partial batch

# Consumer — processes one batch at a time, never holds the full file
# for batch in read_large_csv("/data/events.csv"):
#     load_to_db(batch)

# Generator pipeline — chain lazy transforms
def parse_amounts(rows):
    for row in rows:
        yield {**row, "amount": float(row["amount"])}

def filter_positive(rows):
    for row in rows:
        if row["amount"] > 0:
            yield row

# Compose: nothing runs until the for loop pulls values
# pipeline = filter_positive(parse_amounts(read_large_csv("data.csv")))
# for record in pipeline:
#     ...

# yield from — delegate to a sub-generator
def chain_files(paths: list[str]):
    for path in paths:
        yield from read_large_csv(path)

# Custom iterator class
class CountUpTo:
    def __init__(self, limit: int):
        self.limit = limit
        self.current = 0

    def __iter__(self):
        return self

    def __next__(self):
        if self.current >= self.limit:
            raise StopIteration
        val = self.current
        self.current += 1
        return val

for n in CountUpTo(4):
    print(n)  # 0 1 2 3

# Generator expression vs list comprehension — memory contrast
import sys
big_list = [x * 2 for x in range(1_000_000)]   # allocates full list
big_gen  = (x * 2 for x in range(1_000_000))   # lazy — almost no memory
print(sys.getsizeof(big_list))  # ~8 MB
print(sys.getsizeof(big_gen))   # ~200 bytes
```

> **In interviews:** "Generators are the first tool I reach for when a pipeline step reads more data than fits comfortably in memory. The pattern is: source generator → transform generator → sink — each stage yields one record at a time so peak memory is bounded by the largest single batch, not the full dataset. In a Spark/PySpark context this matters less because Spark manages partitions, but for standalone Python ETL scripts against large files it is essential."

---

### 2.4 Context Managers
> **T2 — Skim**

A context manager guarantees that `__exit__` runs even if the body raises an exception — so resources (files, DB connections, locks) are always released.

```python
# Built-in: file open — closes even on exception
with open("data.csv") as f:
    for line in f:
        process(line)

# Multiple resources in one with statement (Python 3.10+)
with open("input.csv") as src, open("output.csv", "w") as dst:
    dst.write(src.read())

# Custom context manager using __enter__ / __exit__
class DBConnection:
    def __init__(self, dsn: str):
        self.dsn = dsn
        self.conn = None

    def __enter__(self):
        import psycopg2
        self.conn = psycopg2.connect(self.dsn)
        return self.conn

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type:          # exception occurred — rollback
            self.conn.rollback()
        else:
            self.conn.commit()
        self.conn.close()
        return False          # don't suppress the exception

# with DBConnection("postgresql://...") as conn:
#     conn.cursor().execute("INSERT INTO events VALUES (%s)", (row,))

# Easier: use contextlib.contextmanager
from contextlib import contextmanager

@contextmanager
def timer(label: str):
    import time
    t0 = time.perf_counter()
    try:
        yield
    finally:
        elapsed = time.perf_counter() - t0
        print(f"{label}: {elapsed:.3f}s")

with timer("bulk_insert"):
    pass  # your work here
```

> **In interviews:** "I use `contextmanager` to wrap any resource that has an open/close or start/stop lifecycle — DB connections, temp directories, timing blocks. The key property is that `finally:` inside the generator always runs, so you never leak a connection even if the body raises."

---

### 2.5 Decorators
> **T2 — Skim**

A decorator is a callable that takes a function and returns a wrapped version of it.

```python
import functools
import time
import logging

# ── Timing decorator ───────────────────────────────────────────────────────

def timed(func):
    @functools.wraps(func)    # preserves __name__, __doc__
    def wrapper(*args, **kwargs):
        t0 = time.perf_counter()
        result = func(*args, **kwargs)
        elapsed = time.perf_counter() - t0
        print(f"[timed] {func.__name__} took {elapsed:.3f}s")
        return result
    return wrapper

@timed
def load_events(n: int) -> list:
    time.sleep(0.1)
    return list(range(n))

load_events(1000)   # prints: [timed] load_events took 0.101s


# ── Retry decorator with exponential backoff ───────────────────────────────

def retry(max_attempts: int = 3, backoff: float = 0.5, exceptions=(Exception,)):
    """
    Retries the wrapped function up to max_attempts times.
    Waits backoff * 2^(attempt-1) seconds between retries.
    """
    def decorator(func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            for attempt in range(1, max_attempts + 1):
                try:
                    return func(*args, **kwargs)
                except exceptions as e:
                    if attempt == max_attempts:
                        raise
                    wait = backoff * (2 ** (attempt - 1))
                    logging.warning(
                        f"{func.__name__} failed (attempt {attempt}/{max_attempts}): "
                        f"{e}. Retrying in {wait:.1f}s..."
                    )
                    time.sleep(wait)
        return wrapper
    return decorator

@retry(max_attempts=4, backoff=0.5, exceptions=(IOError, TimeoutError))
def fetch_from_api(url: str) -> dict:
    # raise IOError("connection reset")  # uncomment to test retry
    return {"data": "ok"}

fetch_from_api("https://api.example.com/events")


# ── Decorator with arguments — factory pattern ─────────────────────────────

def validate_schema(required_keys: list[str]):
    """Ensures the first positional argument (a dict) has all required keys."""
    def decorator(func):
        @functools.wraps(func)
        def wrapper(record: dict, *args, **kwargs):
            missing = [k for k in required_keys if k not in record]
            if missing:
                raise ValueError(f"Record missing keys: {missing}")
            return func(record, *args, **kwargs)
        return wrapper
    return decorator

@validate_schema(["user_id", "event_type", "timestamp"])
def ingest_event(record: dict) -> None:
    print(f"Ingesting: {record}")

# ingest_event({"user_id": 1, "event_type": "click"})  # raises ValueError
```

> **In interviews:** "I use `@retry` on any external call that can fail transiently — S3 reads, API calls, Glue catalog lookups. The exponential backoff is important: a fixed-delay retry can create a thundering-herd where all callers retry at the same instant. The `@functools.wraps` decorator is non-negotiable — without it, `__name__` and `__doc__` are replaced by `wrapper`, which breaks introspection and logging."

---

### 2.6 Typing and Dataclasses
> **T2 — Skim**

```python
from dataclasses import dataclass, field
from typing import Optional
import datetime

@dataclass
class PipelineEvent:
    event_id: str
    user_id: int
    event_type: str
    amount: float
    occurred_at: datetime.datetime
    tags: list[str] = field(default_factory=list)
    metadata: dict = field(default_factory=dict)
    is_processed: bool = False

    def to_dict(self) -> dict:
        return {
            "event_id": self.event_id,
            "user_id": self.user_id,
            "event_type": self.event_type,
            "amount": self.amount,
            "occurred_at": self.occurred_at.isoformat(),
        }

# Auto-generated __init__, __repr__, __eq__:
e = PipelineEvent(
    event_id="abc123",
    user_id=42,
    event_type="purchase",
    amount=99.99,
    occurred_at=datetime.datetime(2024, 1, 15, 10, 30),
)
print(e)   # PipelineEvent(event_id='abc123', user_id=42, ...)

# Frozen dataclass — immutable (suitable as dict key or set member)
from dataclasses import dataclass

@dataclass(frozen=True)
class PartitionKey:
    date: str
    country: str

pk = PartitionKey("2024-01-15", "US")
seen = {pk}   # hashable because frozen

# Type aliases for complex signatures
from typing import Generator, Iterator

BatchGenerator = Generator[list[dict], None, None]

def read_in_batches(path: str, batch_size: int = 500) -> BatchGenerator:
    ...

# Optional — explicit about nullable fields
def get_user_email(user_id: int) -> Optional[str]:
    ...
```

> **In interviews:** "I use `dataclass` for any structured record that crosses function boundaries — row objects, config objects, pipeline metadata. Compared to a plain dict it gives me type safety, auto `__repr__` for logging, and `__eq__` for tests. For config objects that should never be mutated after creation I use `frozen=True`."

---

### 2.7 Error Handling
> **T2 — Skim**

```python
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Specific exception hierarchy — catch specific before broad
def parse_row(raw: dict) -> dict:
    try:
        return {
            "user_id": int(raw["user_id"]),
            "amount":  float(raw["amount"]),
        }
    except KeyError as e:
        logger.error("Missing field in row: %s — row: %s", e, raw)
        raise
    except (ValueError, TypeError) as e:
        logger.error("Type conversion failed: %s — row: %s", e, raw)
        raise ValueError(f"Unparseable row: {raw}") from e

# Dead-letter queue pattern — process a batch and collect failures
def process_batch(rows: list[dict]) -> tuple[list, list]:
    successes, failures = [], []
    for row in rows:
        try:
            successes.append(parse_row(row))
        except (KeyError, ValueError) as e:
            failures.append({"row": row, "error": str(e)})
    return successes, failures

# Custom exception hierarchy
class PipelineError(Exception):
    """Base for all pipeline errors."""

class SchemaValidationError(PipelineError):
    def __init__(self, field: str, expected: type, got: type):
        super().__init__(f"Field '{field}': expected {expected}, got {got}")
        self.field = field

class UpstreamAPIError(PipelineError):
    def __init__(self, status_code: int, url: str):
        super().__init__(f"API {url} returned {status_code}")
        self.status_code = status_code

# Exception chaining — preserve original cause
def load_config(path: str) -> dict:
    try:
        with open(path) as f:
            import json
            return json.load(f)
    except FileNotFoundError as e:
        raise PipelineError(f"Config not found at {path}") from e
    except json.JSONDecodeError as e:
        raise PipelineError(f"Invalid JSON in config {path}") from e
```

> **In interviews:** "I design exception hierarchies so callers can catch `PipelineError` broadly or specific subclasses narrowly. The `raise X from Y` syntax preserves the original traceback — that context is critical when debugging a production incident. For batch processing I always separate `successes` from `failures` rather than aborting the whole batch on one bad row."

---

### 2.8 Virtualenv and Packaging
> **T3 — Reference only** · table-stakes tooling, not interview material

```bash
# Create and activate a virtual environment
python -m venv .venv
source .venv/bin/activate        # macOS/Linux
# .venv\Scripts\activate         # Windows

# Pin exact versions for reproducibility
pip install requests==2.31.0 httpx==0.27.0
pip freeze > requirements.txt    # lock file

# Modern packaging with pyproject.toml (PEP 517/518)
# pyproject.toml defines build system, dependencies, entry points
# pip install -e .   installs the local package in editable mode

# uv — fast modern replacement for pip + virtualenv
# pip install uv
# uv venv && uv pip install -r requirements.txt   (100x faster than pip)

# Packaging for Lambda / Glue — zip the site-packages
# mkdir package && pip install requests -t package/
# cd package && zip -r ../lambda.zip . && cd .. && zip lambda.zip handler.py
```

> **In interviews:** "For Glue or Lambda I package dependencies into a zip alongside the handler, or use a Lambda Layer. `pip freeze > requirements.txt` is the minimum reproducibility bar. For team repos I prefer `pyproject.toml` with pinned extras — it separates dev dependencies (pytest, black) from runtime ones."

---

## 3. Making API Calls
> 🎯 **T1 — Drill** · DE ingestion bread-and-butter (pagination, retries/backoff, rate-limiting). You've built these for real — own them.

### 3.1 GET, POST, and the Requests Basics

```python
import requests

# GET with query params, custom headers, timeout
resp = requests.get(
    "https://api.example.com/events",
    params={"since": "2024-01-01", "limit": 100},
    headers={"Accept": "application/json"},
    timeout=(3.05, 30),   # (connect_timeout, read_timeout) — always set both
)
resp.raise_for_status()   # raises HTTPError for 4xx/5xx — never skip this
data = resp.json()

# POST with JSON body
payload = {"pipeline": "daily_ingest", "source": "salesforce", "rows": 50000}
resp = requests.post(
    "https://api.example.com/runs",
    json=payload,          # sets Content-Type: application/json automatically
    timeout=(3.05, 30),
)
resp.raise_for_status()
run_id = resp.json()["run_id"]

# Useful response attributes
print(resp.status_code)    # 200, 201, 400, etc.
print(resp.headers)        # dict of response headers
print(resp.elapsed)        # timedelta of the full request
print(resp.url)            # final URL after redirects
```

> **In interviews:** "The two timeout values I always set: connect timeout (~3s) and read timeout (10–60s depending on the API). Missing the connect timeout means a misconfigured DNS can hang your pipeline forever. `raise_for_status()` is mandatory — a 404 or 503 without it returns `None` from `.json()` or silently passes bad data downstream."

---

### 3.2 Authentication

```python
import requests
from requests.auth import HTTPBasicAuth

# API key in header
session = requests.Session()
session.headers.update({"X-API-Key": "secret-key-here"})

# Bearer token (JWT / OAuth2 access token)
access_token = "eyJhbGciOiJSUzI1NiJ9..."
session.headers.update({"Authorization": f"Bearer {access_token}"})

# Basic auth
resp = requests.get(
    "https://api.example.com/data",
    auth=HTTPBasicAuth("username", "password"),
)

# OAuth2 — client credentials flow (machine-to-machine)
def get_access_token(client_id: str, client_secret: str, token_url: str) -> str:
    resp = requests.post(
        token_url,
        data={
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
            "scope": "read:events",
        },
        timeout=(3.05, 30),
    )
    resp.raise_for_status()
    token_data = resp.json()
    return token_data["access_token"]

# token = get_access_token(CLIENT_ID, CLIENT_SECRET, "https://auth.example.com/token")
# session.headers.update({"Authorization": f"Bearer {token}"})
```

---

### 3.3 Pagination

```python
from typing import Generator

# Offset-based pagination
def fetch_all_offset(base_url: str, session: requests.Session) -> Generator:
    limit = 200
    offset = 0
    while True:
        resp = session.get(
            base_url,
            params={"limit": limit, "offset": offset},
            timeout=(3.05, 30),
        )
        resp.raise_for_status()
        data = resp.json()
        records = data["records"]
        yield from records
        if offset + limit >= data["total"]:   # or: len(records) < limit
            break
        offset += limit

# Cursor-based pagination (preferred for large datasets — stable pages)
def fetch_all_cursor(base_url: str, session: requests.Session) -> Generator:
    cursor = None
    while True:
        params = {"page_size": 500}
        if cursor:
            params["cursor"] = cursor
        resp = session.get(base_url, params=params, timeout=(3.05, 30))
        resp.raise_for_status()
        data = resp.json()
        yield from data["items"]
        cursor = data.get("next_cursor")
        if not cursor:
            break

# Link-header pagination (GitHub-style)
def fetch_all_link_header(start_url: str, session: requests.Session) -> Generator:
    url = start_url
    while url:
        resp = session.get(url, timeout=(3.05, 30))
        resp.raise_for_status()
        yield from resp.json()
        # parse Link: <https://...>; rel="next"
        link = resp.headers.get("Link", "")
        next_url = None
        for part in link.split(","):
            if 'rel="next"' in part:
                next_url = part.split(";")[0].strip().strip("<>")
        url = next_url
```

> **In interviews:** "I prefer cursor-based pagination for large datasets — it gives stable pages even if records are inserted or deleted between requests. Offset-based pagination can skip or duplicate records if the underlying data changes while you're paginating. I always check `len(batch) < page_size` as a termination signal in addition to any explicit `has_more` flag — some APIs return an empty next-cursor inconsistently."

---

### 3.4 Retries with Exponential Backoff

```python
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

def make_session(
    total: int = 5,
    backoff_factor: float = 1.0,
    status_forcelist: tuple = (429, 500, 502, 503, 504),
) -> requests.Session:
    """
    Backoff schedule (backoff_factor=1.0):
      retry 1: sleep 1s
      retry 2: sleep 2s
      retry 3: sleep 4s
      retry 4: sleep 8s
      retry 5: sleep 16s
    """
    session = requests.Session()
    retry = Retry(
        total=total,
        backoff_factor=backoff_factor,
        status_forcelist=list(status_forcelist),
        allowed_methods=["GET", "POST", "PUT"],
        respect_retry_after_header=True,   # honour Retry-After from 429
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session

# Alternative: tenacity library (more flexible)
# pip install tenacity
from tenacity import (
    retry, stop_after_attempt, wait_exponential,
    retry_if_exception_type, before_sleep_log
)
import logging

@retry(
    stop=stop_after_attempt(5),
    wait=wait_exponential(multiplier=1, min=1, max=60),
    retry=retry_if_exception_type((requests.HTTPError, requests.ConnectionError)),
    before_sleep=before_sleep_log(logging.getLogger(__name__), logging.WARNING),
)
def call_api(url: str) -> dict:
    resp = requests.get(url, timeout=(3.05, 30))
    resp.raise_for_status()
    return resp.json()
```

> **In interviews:** "Exponential backoff is important because if your pipeline and a hundred other clients all retry at the same fixed interval, you create a thundering herd that amplifies the outage. Jitter (adding a random offset to the sleep) breaks the synchronisation. `urllib3.Retry` with `respect_retry_after_header=True` is important for APIs that return a `Retry-After` header on 429 — honour it rather than ignoring it."

---

### 3.5 Rate Limiting

```python
import time

class TokenBucketRateLimiter:
    """
    Token bucket algorithm: allows bursts up to `capacity` then refills
    at `rate` tokens/second.
    """
    def __init__(self, rate: float, capacity: float = None):
        self.rate = rate
        self.capacity = capacity or rate
        self._tokens = self.capacity
        self._last_refill = time.monotonic()

    def _refill(self):
        now = time.monotonic()
        elapsed = now - self._last_refill
        self._tokens = min(self.capacity, self._tokens + elapsed * self.rate)
        self._last_refill = now

    def acquire(self, tokens: float = 1.0):
        """Block until a token is available."""
        while True:
            self._refill()
            if self._tokens >= tokens:
                self._tokens -= tokens
                return
            time.sleep(tokens / self.rate)

# 10 requests per second with a burst allowance of 20
limiter = TokenBucketRateLimiter(rate=10, capacity=20)

def call_with_rate_limit(url: str) -> dict:
    limiter.acquire()
    resp = requests.get(url, timeout=(3.05, 30))
    resp.raise_for_status()
    return resp.json()
```

---

### 3.6 Streaming Large Responses

```python
import json
import requests

def stream_jsonl_response(url: str, session: requests.Session):
    """
    Streams a JSONL (newline-delimited JSON) response without loading
    the full body into memory.  Useful for exports that return millions
    of records.
    """
    with session.get(url, stream=True, timeout=(3.05, 300)) as resp:
        resp.raise_for_status()
        for line in resp.iter_lines(chunk_size=8192):
            if line:
                yield json.loads(line)

def stream_binary_to_s3(url: str, s3_key: str, session: requests.Session):
    """Streams a large binary (e.g., CSV export) directly to S3."""
    import boto3
    s3 = boto3.client("s3")
    mpu = s3.create_multipart_upload(Bucket="my-bucket", Key=s3_key)
    upload_id = mpu["UploadId"]
    parts = []
    part_number = 1
    buffer = b""

    with session.get(url, stream=True, timeout=(3.05, 3600)) as resp:
        resp.raise_for_status()
        for chunk in resp.iter_content(chunk_size=5 * 1024 * 1024):  # 5 MB
            buffer += chunk
            if len(buffer) >= 5 * 1024 * 1024:
                part = s3.upload_part(
                    Bucket="my-bucket", Key=s3_key,
                    UploadId=upload_id, PartNumber=part_number, Body=buffer,
                )
                parts.append({"PartNumber": part_number, "ETag": part["ETag"]})
                part_number += 1
                buffer = b""

    # upload remaining buffer
    if buffer:
        part = s3.upload_part(
            Bucket="my-bucket", Key=s3_key,
            UploadId=upload_id, PartNumber=part_number, Body=buffer,
        )
        parts.append({"PartNumber": part_number, "ETag": part["ETag"]})

    s3.complete_multipart_upload(
        Bucket="my-bucket", Key=s3_key, UploadId=upload_id,
        MultipartUpload={"Parts": parts},
    )
```

---

### 3.7 Async API Calls with httpx / aiohttp

```python
import asyncio
import httpx

# httpx — drop-in async replacement for requests
async def fetch_one(client: httpx.AsyncClient, url: str, params: dict) -> dict:
    resp = await client.get(url, params=params, timeout=30)
    resp.raise_for_status()
    return resp.json()

async def fetch_all_endpoints(endpoints: list[str]) -> list[dict]:
    """Fan out across many endpoints concurrently."""
    sem = asyncio.Semaphore(20)   # cap at 20 concurrent connections

    async def bounded_fetch(client: httpx.AsyncClient, url: str) -> dict:
        async with sem:
            return await fetch_one(client, url, {})

    async with httpx.AsyncClient() as client:
        tasks = [bounded_fetch(client, url) for url in endpoints]
        results = await asyncio.gather(*tasks, return_exceptions=True)

    return [r for r in results if not isinstance(r, Exception)]

# Run it
# urls = [f"https://api.example.com/entity/{i}" for i in range(500)]
# records = asyncio.run(fetch_all_endpoints(urls))

# aiohttp alternative (lower-level, slightly faster for extreme throughput)
import aiohttp

async def fetch_all_aiohttp(urls: list[str]) -> list[dict]:
    sem = asyncio.Semaphore(20)
    async def fetch(session: aiohttp.ClientSession, url: str) -> dict:
        async with sem:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=30)) as resp:
                resp.raise_for_status()
                return await resp.json()

    async with aiohttp.ClientSession() as session:
        tasks = [fetch(session, url) for url in urls]
        return await asyncio.gather(*tasks, return_exceptions=True)
```

> **In interviews:** "When I need to fan out across hundreds of API endpoints I use `asyncio.gather` with a `Semaphore` rather than threads. A thread per request at 500 endpoints would spawn 500 threads — OS scheduling overhead gets significant. The event loop with a semaphore achieves the same concurrency with a single thread. `httpx` is my default because its API mirrors `requests` and it supports both sync and async modes."

---

## 4. API Types — When to Use Each
> **T3 — Reference only** · Architecture-awareness, not Python coding. Be able to say one sentence on each; don't study internals. SOAP especially is near-dead for greenfield DE.

### 4.1 REST

REST (Representational State Transfer) uses HTTP verbs to operate on resources identified by URLs.

```
Verb    | Semantics                        | Idempotent? | Safe?
--------|----------------------------------|-------------|------
GET     | Read a resource                  | YES         | YES
POST    | Create a new resource            | NO          | NO
PUT     | Replace a resource entirely      | YES         | NO
PATCH   | Partially update a resource      | NO*         | NO
DELETE  | Delete a resource                | YES         | NO
```

*PATCH can be idempotent if implemented that way, but is not required to be.

**Idempotent** means calling it N times produces the same result as calling it once. GET/PUT/DELETE are idempotent — safe to retry. POST is not — retrying can create duplicates.

**Status code families:**

```
1xx — Informational   (100 Continue, 101 Switching Protocols)
2xx — Success         (200 OK, 201 Created, 204 No Content)
3xx — Redirection     (301 Moved Permanently, 304 Not Modified)
4xx — Client error    (400 Bad Request, 401 Unauthorized, 403 Forbidden,
                       404 Not Found, 422 Unprocessable Entity, 429 Too Many Requests)
5xx — Server error    (500 Internal Server Error, 502 Bad Gateway,
                       503 Service Unavailable, 504 Gateway Timeout)
```

> **In interviews:** "The idempotency of GET/PUT/DELETE is why they are safe to retry on network failure. POST is not idempotent — if I must retry a POST I include a client-generated idempotency key in the request header (`Idempotency-Key: <uuid>`) so the server can detect and deduplicate the duplicate request."

### 4.2 GraphQL

```python
import requests

# Single endpoint — client specifies exactly which fields to return
GRAPHQL_ENDPOINT = "https://api.github.com/graphql"

query = """
query GetUser($login: String!) {
  user(login: $login) {
    name
    email
    repositories(first: 5, orderBy: {field: UPDATED_AT, direction: DESC}) {
      nodes {
        name
        stargazerCount
      }
    }
  }
}
"""

resp = requests.post(
    GRAPHQL_ENDPOINT,
    json={"query": query, "variables": {"login": "octocat"}},
    headers={"Authorization": f"Bearer {GITHUB_TOKEN}"},
    timeout=(3.05, 30),
)
resp.raise_for_status()
data = resp.json()["data"]["user"]
```

**Key properties:**
- One endpoint (`/graphql`) handles all operations.
- Client specifies exactly which fields to return — no over-fetching.
- All requests use POST (even reads).
- Mutations are the write equivalent of REST POST/PUT/DELETE.
- Errors are in the response body (`errors` field) even with a 200 status — check for them.

> **In interviews:** "GraphQL is compelling for DE when we need to pull from a source that has a very wide schema but we only need 5 of 50 fields per ingest run — we avoid fetching and deserialising the other 45 fields. The downside is caching is harder (all POSTs) and pagination varies by implementation. I also check `resp.json().get('errors')` because GraphQL can return partial data with 200 OK."

### 4.3 gRPC

```python
# gRPC uses .proto files to define the service and message types
# Compile with: python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. events.proto

# events.proto
"""
syntax = "proto3";

service EventService {
  rpc GetEvents (EventRequest) returns (EventResponse);
  rpc StreamEvents (EventRequest) returns (stream Event);   // server-side streaming
}

message EventRequest {
  string user_id = 1;
  int64 since_ts = 2;
}

message Event {
  string event_id = 1;
  string event_type = 2;
  double amount = 3;
}

message EventResponse {
  repeated Event events = 1;
}
"""

# Client usage (after proto compilation)
import grpc
# import events_pb2, events_pb2_grpc

# channel = grpc.insecure_channel("api.example.com:50051")
# stub = events_pb2_grpc.EventServiceStub(channel)
# request = events_pb2.EventRequest(user_id="42", since_ts=1700000000)
# response = stub.GetEvents(request)
# for event in response.events:
#     print(event.event_id, event.amount)

# Server-side streaming (unary request, stream of responses)
# for event in stub.StreamEvents(request):
#     process(event)
```

**Key properties:**
- Binary serialisation via Protocol Buffers — much smaller than JSON.
- HTTP/2 — multiplexed streams, header compression, bidirectional streaming.
- Four patterns: unary, server streaming, client streaming, bidirectional streaming.
- Strongly typed contracts via `.proto` files — breaking changes are explicit.
- Not human-readable (binary) — harder to debug without tooling.

### 4.4 SOAP (Brief)

SOAP (Simple Object Access Protocol) is XML-based, older, common in enterprise systems (SAP, Oracle, financial institutions).

```python
import requests

# SOAP request is an HTTP POST with an XML body
envelope = """<?xml version="1.0"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <GetInvoice xmlns="http://finance.example.com/">
      <InvoiceId>INV-12345</InvoiceId>
    </GetInvoice>
  </soap:Body>
</soap:Envelope>"""

resp = requests.post(
    "https://finance.example.com/InvoiceService",
    data=envelope,
    headers={"Content-Type": "text/xml; charset=utf-8",
             "SOAPAction": "http://finance.example.com/GetInvoice"},
    timeout=(3.05, 30),
)
# Parse XML response with lxml or xml.etree.ElementTree
```

> **In interviews:** "SOAP comes up when integrating with legacy ERP systems (SAP, Oracle Financials). The `zeep` Python library handles WSDL parsing and message construction so you don't hand-craft XML. The main pain points are WSDL versioning and the verbose XML overhead."

### 4.5 Webhooks

```python
# Webhooks reverse the poll/push direction.
# Instead of your pipeline asking the API for new events,
# the API POSTs events to YOUR endpoint when they occur.

# Receiving webhooks — a minimal Flask receiver
from flask import Flask, request, jsonify
import hmac
import hashlib

app = Flask(__name__)
WEBHOOK_SECRET = b"your-shared-secret"

@app.route("/webhook/events", methods=["POST"])
def receive_webhook():
    # Verify the HMAC signature to ensure the request is genuine
    sig = request.headers.get("X-Signature-256", "")
    body = request.get_data()
    expected = "sha256=" + hmac.new(WEBHOOK_SECRET, body, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(sig, expected):
        return jsonify({"error": "invalid signature"}), 401

    event = request.get_json()
    # Acknowledge immediately — process async to avoid timeout
    enqueue_for_processing(event)   # push to SQS / Kafka
    return jsonify({"received": True}), 200
```

**Push vs pull:**

| | Pull (polling) | Push (webhook) |
|---|---|---|
| Who initiates | Your pipeline | The source system |
| Latency | Depends on poll interval | Near real-time |
| Missed events | Re-poll catches them | Must handle retries from sender |
| Rate limiting | You control it | Source can overwhelm you |
| Reliability | You control retry | Source must retry on your failures |

> **In interviews:** "The two rules for receiving webhooks: respond fast (within 200–500ms) and process async. If my processing takes 30 seconds, the sender times out and retries — I get duplicates. So I immediately push the raw payload to SQS and return 200, then process from SQS with idempotency checks. I also verify the HMAC signature — without this any client can forge events."

### 4.6 Comparison Table

| Dimension | REST | GraphQL | gRPC | SOAP | Webhooks |
|---|---|---|---|---|---|
| Transport | HTTP/1.1 or 2 | HTTP/1.1 or 2 | HTTP/2 | HTTP(S) | HTTP/1.1 or 2 |
| Format | JSON (usually) | JSON | Protobuf (binary) | XML | JSON / XML |
| Schema contract | OpenAPI (opt) | Schema required | `.proto` required | WSDL required | Event spec (opt) |
| Over-fetching | Common | Eliminated by design | Eliminated by proto | Common | N/A |
| Streaming | Chunked/SSE | Subscriptions | Native (4 modes) | No | Push model |
| Human-readable | Yes | Yes | No | Yes (verbose) | Yes |
| IDE tooling | Excellent | Good | Good | Moderate | N/A |
| When to choose | General-purpose APIs, wide ecosystem | Complex queries over large schemas | Internal microservices, high-throughput, streaming | Legacy enterprise ERP | Real-time event push, low-latency alerting |

---

## 5. Concurrency, Parallelism, Cores, and Tasks
> 🎯 **T1 — Drill** · The Python systems question for DEs — GIL, threads vs processes, cores, asyncio. High-signal; expect it.

### 5.1 The GIL — What It Is and Why It Matters

The **GIL** (Global Interpreter Lock) is a mutex inside CPython that ensures only one thread executes Python bytecode at any given moment. It exists because CPython's memory management (reference counting) is not thread-safe.

```
Thread A: running Python code (holds GIL)
Thread B: waiting for GIL ← blocked even on a 16-core machine
Thread C: waiting for GIL ← same

→ On 16 cores, 16 Python threads still only use 1 core for CPU work.
```

**When the GIL is RELEASED:**
- `time.sleep()` — the OS does the waiting
- Network I/O (socket read/write)
- File I/O
- C extension calls that release it explicitly (NumPy, pandas operations, `hashlib`)

**When the GIL is HELD:**
- Pure Python loops, arithmetic, string operations
- Anything that calls Python bytecode

```python
import threading
import time

# Demonstrate GIL killing CPU parallelism
def count(n: int) -> int:
    total = 0
    for i in range(n):
        total += i
    return total

N = 50_000_000

# Single thread
t0 = time.perf_counter()
count(N)
single_time = time.perf_counter() - t0

# Two threads — you'd expect ~2x speedup on a 2+ core machine
results = []
def worker():
    results.append(count(N // 2))

t0 = time.perf_counter()
t1 = threading.Thread(target=worker)
t2 = threading.Thread(target=worker)
t1.start(); t2.start()
t1.join();  t2.join()
thread_time = time.perf_counter() - t0

print(f"Single thread : {single_time:.2f}s")
print(f"Two threads   : {thread_time:.2f}s  <- ~same or SLOWER (GIL + context switching)")
# Expected: thread_time ≈ single_time, not 0.5 * single_time
```

> **In interviews:** "The GIL is CPython-specific. Jython and IronPython don't have it. PyPy has one but it's being phased out. The practical rule: if you're using CPython (which you almost certainly are), use threads for I/O-bound work and processes for CPU-bound work. There is no way to remove the GIL without breaking backwards compatibility with C extensions — PEP 703 (Python 3.13+) makes it optional per-interpreter but it's not the default yet."

---

### 5.2 Threads vs Processes vs Asyncio — Decision Guide

| Workload type | Best tool | Why |
|---|---|---|
| I/O-bound, many tasks | `asyncio` | Single thread, GIL irrelevant, lowest overhead per "task" |
| I/O-bound, legacy/blocking code | `ThreadPoolExecutor` | Threads release GIL during I/O; works with any blocking library |
| CPU-bound | `ProcessPoolExecutor` | Each process has its own GIL; OS schedules on separate cores |
| CPU-bound + I/O-bound mixed | `ProcessPoolExecutor` for CPU, `asyncio` for I/O, or pipeline them | Match the tool to each leg |
| Ordered, sequential by design | Neither — just a loop | Concurrency adds overhead; only parallelise if there's a benefit |

**The single most important rule:**

```
I/O-bound (waiting) → threads or asyncio
CPU-bound (computing) → processes
```

---

### 5.3 ThreadPoolExecutor

```python
import concurrent.futures
import time
import os
import requests

# I/O-bound: download N pages concurrently
def fetch_url(url: str) -> tuple[str, int]:
    resp = requests.get(url, timeout=10)
    return url, resp.status_code

urls = [f"https://httpbin.org/delay/0?n={i}" for i in range(20)]

# Sizing rule: min(32, n_tasks + 4) is Python's default for I/O
max_workers = min(32, len(urls) + 4)

with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as pool:
    # map — simpler; order preserved; raises on first exception
    for url, status in pool.map(fetch_url, urls):
        print(f"{url}: {status}")

# submit + as_completed — richer; results arrive as each finishes
with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as pool:
    future_to_url = {pool.submit(fetch_url, url): url for url in urls}
    for future in concurrent.futures.as_completed(future_to_url):
        url = future_to_url[future]
        try:
            _, status = future.result()
            print(f"{url}: {status}")
        except Exception as e:
            print(f"{url} failed: {e}")

# Pool sizing for I/O-bound:
# Each thread blocks most of the time waiting for network.
# Having 50+ threads waiting is fine — they use almost no CPU.
# Rule: workers ≈ number of concurrent API endpoints you want to hit
# Upper bound: watch for too many open connections hitting rate limits
```

---

### 5.4 ProcessPoolExecutor

```python
import concurrent.futures
import os
import math

# CPU-bound: count primes in parallel
def count_primes(limit: int) -> int:
    def is_prime(n):
        if n < 2: return False
        for i in range(2, int(math.sqrt(n)) + 1):
            if n % i == 0: return False
        return True
    return sum(1 for i in range(2, limit) if is_prime(i))

def parse_and_transform_file(path: str) -> dict:
    """Simulates CPU-bound parsing of a large file (CSV parsing, regex, etc.)"""
    # In real use: pd.read_csv(path), heavy transforms, schema validation
    return {"path": path, "rows": 0}

# Sizing rule: os.cpu_count() — one process per physical core
n_cores = os.cpu_count()
chunks = [100_000 + i * 10_000 for i in range(n_cores)]   # different chunk sizes

with concurrent.futures.ProcessPoolExecutor(max_workers=n_cores) as pool:
    results = list(pool.map(count_primes, chunks))

print(f"Prime counts: {results}")

# IMPORTANT constraints for ProcessPoolExecutor:
# 1. Arguments and return values must be picklable (no lambdas, no local functions)
# 2. Top-level functions only — can't be defined inside __main__ block
# 3. Startup cost: ~100ms per process (spawn a new Python interpreter)
# 4. Use if __name__ == "__main__": guard on Windows/macOS (spawn start method)

# Sharing data between processes — use a manager or return values
# DO NOT use shared mutable state (list, dict) without multiprocessing.Manager

# Pool sizing for CPU-bound:
# More workers than CPU cores = context switching overhead, not speedup
# Less workers than cores = cores idle
# Optimal: os.cpu_count() (or os.cpu_count() - 1 on shared machines)
```

> **In interviews:** "Two gotchas with ProcessPoolExecutor: function arguments must be picklable (no lambdas, no closures over local state), and on macOS/Windows the default start method is 'spawn' not 'fork', so all top-level imports run again in each worker. On Linux the default is 'fork' — the child inherits file descriptors including DB connections, which can cause 'connection already closed' bugs. I set `multiprocessing.set_start_method('spawn')` explicitly to be safe across platforms."

---

### 5.5 Asyncio — async/await and asyncio.gather

```python
import asyncio
import httpx
import time

# Basic coroutine
async def fetch(client: httpx.AsyncClient, url: str) -> dict:
    resp = await client.get(url, timeout=30)   # yields to event loop during wait
    resp.raise_for_status()
    return resp.json()

# asyncio.gather — runs N coroutines concurrently, returns when all complete
async def ingest_all_endpoints(base_url: str, entity_ids: list[int]) -> list[dict]:
    sem = asyncio.Semaphore(10)    # max 10 concurrent requests

    async def bounded_fetch(client: httpx.AsyncClient, eid: int) -> dict:
        async with sem:
            url = f"{base_url}/entities/{eid}"
            return await fetch(client, url)

    async with httpx.AsyncClient() as client:
        tasks = [bounded_fetch(client, eid) for eid in entity_ids]
        results = await asyncio.gather(*tasks, return_exceptions=True)

    # separate successes from failures
    records = [r for r in results if not isinstance(r, Exception)]
    errors  = [r for r in results if isinstance(r, Exception)]
    if errors:
        print(f"{len(errors)} errors occurred")
    return records

# asyncio.create_task — fire and forget, can be awaited later
async def pipeline():
    async with httpx.AsyncClient() as client:
        task_a = asyncio.create_task(fetch(client, "https://api.example.com/users"))
        task_b = asyncio.create_task(fetch(client, "https://api.example.com/orders"))
        users = await task_a
        orders = await task_b

# Run CPU-bound work from async context without blocking the event loop
async def hybrid_pipeline(file_paths: list[str]) -> list[dict]:
    """
    Fetch metadata async (I/O), then parse files in processes (CPU),
    without blocking the event loop during the CPU work.
    """
    import concurrent.futures

    loop = asyncio.get_event_loop()

    def cpu_parse(path: str) -> dict:
        # heavy parsing here
        return {"path": path}

    with concurrent.futures.ProcessPoolExecutor() as pool:
        tasks = [
            loop.run_in_executor(pool, cpu_parse, path)
            for path in file_paths
        ]
        results = await asyncio.gather(*tasks)
    return list(results)

# Entry point
# asyncio.run(ingest_all_endpoints("https://api.example.com", list(range(500))))
```

**asyncio vs threads — when asyncio wins:**
- Thousands of concurrent connections — one thread per connection is prohibitive
- Tight control over concurrency via `Semaphore`
- Event-driven architecture (WebSockets, streaming APIs)
- New code where you control all async calls end-to-end

**asyncio limitations:**
- Cannot use blocking libraries (blocking `requests`, `psycopg2`, `boto3` S3) directly — they block the event loop
- Debugging stack traces are harder to read
- Library must support `async/await` or you wrap in `run_in_executor`

---

### 5.6 Cores vs Threads vs Tasks — Plain English

```
Physical core
  └── The actual silicon ALU on the CPU die.
      A 4-core CPU has 4 independent compute units.
      Each can execute one stream of instructions at a time.

Logical core (hardware thread / hyperthread)
  └── Intel Hyper-Threading / AMD SMT: each physical core exposes 2 logical cores.
      They share the core's ALUs but have separate registers/states.
      Gives ~30–40% extra throughput for mixed workloads.
      os.cpu_count() returns logical cores.

OS thread
  └── The OS scheduling unit.  The OS scheduler assigns OS threads to logical cores.
      Context switching (saving/restoring registers) costs ~1–10 µs.
      Python threading.Thread creates an OS thread.
      Many OS threads can exist, but only as many as logical cores run in parallel.

Python thread (threading.Thread)
  └── Mapped 1:1 to OS threads.
      GIL ensures only ONE Python thread runs bytecode at a time.
      Useful for I/O because the GIL is released during I/O waits.

Python process (multiprocessing.Process)
  └── Separate OS process, separate Python interpreter, separate GIL.
      True parallelism: N processes can run on N cores simultaneously.
      Higher cost: ~100ms startup, inter-process communication via pipes/queues.

asyncio task (asyncio.Task)
  └── A coroutine scheduled on the event loop.
      NOT an OS thread — runs on ONE OS thread.
      "Concurrency without parallelism" — cooperative multitasking.
      Thousands of tasks cost almost nothing (no OS thread per task).
      Switches at every `await` — never preempted.
```

```
Scenario: 8-core machine (16 logical with HT), running Python

CPU-bound work:
  ✓ ProcessPoolExecutor(max_workers=8)  → 8 processes → 8 physical cores busy
  ✗ ThreadPoolExecutor(max_workers=16) → 16 threads → GIL → 1 core busy

I/O-bound work (network calls):
  ✓ asyncio + asyncio.gather (100 tasks) → 1 thread, 100 concurrent waits
  ✓ ThreadPoolExecutor(max_workers=100)  → 100 threads, 100 concurrent waits
                                           (more memory, similar throughput)
  ✗ Sequential loop (100 calls)         → 1 at a time, 100x slower
```

---

### 5.7 DE Example A — Parallel API Ingestion (I/O-bound)

Scenario: ingest data from 200 REST endpoints, each taking 300–500ms. Sequential = 200 × 400ms = 80 seconds. With concurrency = ~400ms.

```python
import asyncio
import httpx
import time
from dataclasses import dataclass

@dataclass
class EndpointResult:
    endpoint_id: int
    records: list[dict]
    error: str | None = None

async def ingest_endpoint(
    client: httpx.AsyncClient,
    sem: asyncio.Semaphore,
    endpoint_id: int,
    base_url: str,
) -> EndpointResult:
    async with sem:
        try:
            resp = await client.get(
                f"{base_url}/source/{endpoint_id}/events",
                timeout=30,
            )
            resp.raise_for_status()
            return EndpointResult(endpoint_id=endpoint_id, records=resp.json())
        except Exception as e:
            return EndpointResult(endpoint_id=endpoint_id, records=[], error=str(e))

async def parallel_ingest(base_url: str, endpoint_ids: list[int]) -> list[EndpointResult]:
    sem = asyncio.Semaphore(25)    # 25 concurrent API connections
    async with httpx.AsyncClient() as client:
        tasks = [
            ingest_endpoint(client, sem, eid, base_url)
            for eid in endpoint_ids
        ]
        return await asyncio.gather(*tasks)

# asyncio.run(parallel_ingest("https://api.example.com", list(range(200))))

# Why not threads here?
# With 200 threads: 200 OS threads × ~8 KB stack = ~1.6 MB just for stacks
# plus OS scheduling overhead.  asyncio with a semaphore(25) uses ONE thread
# and 25 concurrent open connections — far lower resource usage.
```

---

### 5.8 DE Example B — Parallel File Parsing (CPU-bound)

Scenario: transform 50 large CSV files (100 MB each). Each file requires heavy parsing, type coercion, and schema validation. Sequential = 50 × 2s = 100 seconds. With 8 processes = ~12 seconds.

```python
import concurrent.futures
import os
import csv
import time
from pathlib import Path

def parse_and_validate_file(path: str) -> dict:
    """
    CPU-bound: reads CSV, validates schema, coerces types, computes aggregates.
    Runs in its own process — no GIL contention.
    """
    rows_ok = 0
    rows_bad = 0
    total_amount = 0.0

    with open(path) as f:
        reader = csv.DictReader(f)
        for row in reader:
            try:
                amount = float(row["amount"])
                _ = int(row["user_id"])      # validate type
                if amount <= 0:
                    raise ValueError("non-positive amount")
                total_amount += amount
                rows_ok += 1
            except (KeyError, ValueError):
                rows_bad += 1

    return {
        "path": path,
        "rows_ok": rows_ok,
        "rows_bad": rows_bad,
        "total_amount": total_amount,
    }

def parallel_file_transform(file_paths: list[str]) -> list[dict]:
    n_workers = os.cpu_count()          # one process per core
    print(f"Processing {len(file_paths)} files on {n_workers} cores")

    t0 = time.perf_counter()
    with concurrent.futures.ProcessPoolExecutor(max_workers=n_workers) as pool:
        results = list(pool.map(parse_and_validate_file, file_paths))
    elapsed = time.perf_counter() - t0

    total_rows = sum(r["rows_ok"] for r in results)
    print(f"Done in {elapsed:.2f}s — {total_rows} valid rows across {len(file_paths)} files")
    return results

# Why not threads here?
# parse_and_validate_file is pure Python computation — the GIL is held the
# entire time.  8 threads on 8 cores would still run one at a time.
# 8 processes each have their own GIL and run truly in parallel on 8 cores.

# if __name__ == "__main__":
#     files = list(Path("/data/csv_exports/").glob("*.csv"))
#     parallel_file_transform([str(f) for f in files])
```

> **In interviews:** "The two canonical DE examples: fan-out across many API endpoints (I/O-bound → asyncio or threads), and parallel processing of many large files (CPU-bound → processes). If I reach for `ThreadPoolExecutor` on a CPU-heavy task, the GIL ensures I get context-switch overhead with no speedup. If I reach for `asyncio` on blocking library calls, I block the event loop. Matching the tool to the bottleneck is the whole game."

---

### 5.9 The Four Approaches Side by Side — One Runnable File

A single file that lays out all four models in the same shape (`sync → threading →
multiprocessing → asyncio`), so the *only* thing that changes between them is the
concurrency mechanism. This is the cleanest way to internalize the decision rule:
**threading & asyncio for I/O-bound, multiprocessing for CPU-bound.**

Runnable copy: `hands_on/python/gil_demos/03_four_approaches_side_by_side.ipynb` (workers in `gil_workers.py` so ProcessPool runs inside Jupyter).

```python
import time
import asyncio
from concurrent.futures import ThreadPoolExecutor, ProcessPoolExecutor, as_completed

TASKS = 5
MAX_WORKERS = 5

# 1. SYNCHRONOUS BASELINE ────────────────────────────────────────────────────
def do_work(task_id, duration=1.0):
    """I/O-bound stand-in: a network request / file read. Here it just 'waits'."""
    time.sleep(duration)
    return f"Task {task_id} completed"

def run_sync():
    """One task, wait, next task. Simple but slow."""
    results = []
    for i in range(TASKS):
        result = do_work(i)
        results.append(result)
    return results

# 2. THREADING — I/O-bound (GIL released while a thread waits) ────────────────
def run_threading():
    results = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = [executor.submit(do_work, i, 0.1) for i in range(TASKS)]
        for future in as_completed(futures):     # collect as they finish
            results.append(future.result())
    return results

# 3. MULTIPROCESSING — CPU-bound (each process has its own GIL) ───────────────
def do_cpu_work(task_id):
    """CPU-bound: actual computation, not waiting."""
    result = 0
    for i in range(10_000_000):
        result += i * i
    return f"Task {task_id} computed {result}"

def run_multiprocessing():
    results = []
    with ProcessPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = [executor.submit(do_cpu_work, i) for i in range(TASKS)]
        for future in as_completed(futures):
            results.append(future.result())
    return results

# 4. ASYNCIO — I/O-bound; single thread + event loop ─────────────────────────
async def do_async_work(task_id, duration=1.0):
    await asyncio.sleep(duration)                # non-blocking; yields to the loop
    return f"Task {task_id} completed"

async def run_async():
    tasks = [do_async_work(i) for i in range(TASKS)]
    results = await asyncio.gather(*tasks)       # run all concurrently
    return results

# ─────────────────────────────────────────────────────────────────────────────
if __name__ == "__main__":          # the guard is REQUIRED for ProcessPool
    for label, fn in [("SYNC", run_sync), ("THREADING", run_threading),
                      ("MULTIPROCESS", run_multiprocessing)]:
        start = time.perf_counter()
        fn()
        print(f"{label:13}: {time.perf_counter() - start:.2f} s")

    start = time.perf_counter()
    asyncio.run(run_async())        # asyncio has its own entry point
    print(f"{'ASYNCIO':13}: {time.perf_counter() - start:.2f} s")
```

**Measured (8-core Mac):**
```
SYNC          : 5.02 s   (5 tasks × 1.0 s, one after another)
THREADING     : 0.11 s   (5 × 0.1 s waits overlap)
MULTIPROCESS  : 0.60 s   (5 CPU tasks run in parallel)
ASYNCIO       : 1.00 s   (5 × 1.0 s waits overlap into one)
```

> ⚠️ **Don't read these four numbers as a fair race.** The durations differ on purpose:
> the threading task sleeps `0.1 s` while sync and asyncio sleep `1.0 s`. So threading only
> *looks* fastest because its tasks are 10× shorter. **On equal durations, threading and
> asyncio are equivalent for I/O-bound work** — both overlap the waits. The real takeaways
> are the *comparisons within a column*: sync 5.0 s → asyncio 1.0 s is the 5× I/O win, and
> multiprocessing is what makes the *CPU* task parallel (threading on `do_cpu_work` would
> show no speedup — see §5.1).

**Why each entry point differs:**
- `ThreadPoolExecutor` / `ProcessPoolExecutor` share an identical interface — `submit()` +
  `as_completed()`. Swapping Thread→Process is a one-word change, which is the point.
- `asyncio.gather(*tasks)` launches every coroutine and waits for all; `asyncio.run(...)`
  is the top-level entry that starts the event loop.
- `if __name__ == "__main__":` is mandatory for `ProcessPoolExecutor` (children re-import
  the module; without the guard they'd recursively spawn). See §5.4.

---

## 6. Q&A — Deep Dives

**Q1: What is the GIL and why does it exist?**

The GIL is a mutex in CPython that ensures only one thread can execute Python bytecode at a time. It exists because CPython uses reference counting for memory management — incrementing and decrementing reference counts must be atomic, and a mutex is simpler than making every reference count operation lock-free. The cost: CPU-bound code cannot be parallelised with threads in CPython. The GIL is released during I/O (network, disk, C extensions that opt out), which is why threads work fine for I/O-bound work.

---

**Q2: When do you use threads vs processes?**

Threads for I/O-bound work (API calls, DB queries, file reads) — the GIL is released during I/O, so threads genuinely overlap. Processes for CPU-bound work (parsing, compression, mathematical transforms) — each process has its own GIL, so they run truly in parallel on separate cores. A practical check: if most of your wall-clock time is `time.sleep()` / waiting for network / waiting for disk, use threads or asyncio. If most of your wall-clock time is Python loops and arithmetic, use processes.

---

**Q3: How is asyncio different from threads for I/O-bound work?**

Both achieve concurrency for I/O-bound work, but through different mechanisms. Threads use OS preemptive scheduling — the OS can switch between them at any point. Asyncio uses cooperative scheduling — a coroutine runs until it explicitly `await`s something, then yields control back to the event loop. Asyncio is generally more efficient at large scale (thousands of concurrent connections) because it uses one OS thread instead of one thread per task. The trade-off: asyncio requires the entire call stack to be async — one blocking call anywhere freezes the event loop. Threads work with any blocking library without modification.

---

**Q4: Why does multiprocessing speed up CPU-bound work but threading doesn't?**

Threading doesn't help CPU-bound work because the GIL allows only one thread to run Python bytecode at a time — all other threads sit waiting for the lock, even on a 16-core machine. Multiprocessing creates separate processes, each with their own Python interpreter and their own GIL. The OS schedules them on separate physical cores simultaneously. The cost: process startup (~100ms per worker) and serialisation overhead for passing data between processes via pickle.

---

**Q5: How do you choose the right pool size for ThreadPoolExecutor and ProcessPoolExecutor?**

For `ProcessPoolExecutor`: `os.cpu_count()` — one process per logical core. More than this causes context-switch overhead with no throughput gain. On shared machines I use `os.cpu_count() - 1` to leave headroom.

For `ThreadPoolExecutor` (I/O-bound): Python's default is `min(32, os.cpu_count() + 4)`, which is a reasonable starting point. In practice I size it to the number of concurrent connections I'm comfortable maintaining to the target API — often 10–50 for external APIs (to respect rate limits), up to a few hundred for internal services. Watch for 429 responses from rate-limited APIs as a signal to reduce the pool size.

---

**Q6: Walk me through retries with exponential backoff and explain why linear backoff is worse.**

On a transient failure (503, network timeout), I retry the request rather than failing the pipeline. Exponential backoff means the wait between retries doubles each time: 1s, 2s, 4s, 8s, 16s. Linear backoff (retry every 5 seconds) is worse because if many clients are all retrying at the same interval, they hit the server in a synchronised wave — amplifying the outage. Exponential backoff with jitter (adding a random offset) breaks synchronisation across clients. In practice I use `urllib3.Retry` with `backoff_factor` for `requests`, or `tenacity` for more complex policies. For 429 responses I also respect the `Retry-After` header if the API sends one.

---

**Q7: Which HTTP verbs are idempotent and why does it matter for retries?**

GET, PUT, and DELETE are idempotent — calling them N times produces the same result as calling them once. POST is not idempotent — retrying a POST can create duplicate records. This matters for retries because: if a POST times out, I don't know whether the server processed the request before the timeout. Safe to retry: GET (reads), PUT (full replace — the final state is the same), DELETE (deleting an already-deleted resource returns 404 but the state is the same). Not safe to retry blindly: POST. Mitigation: include a client-generated `Idempotency-Key` header in POSTs so the server can detect and ignore duplicate submissions.

---

**Q8: Why do generators use less memory than lists for large datasets?**

A list comprehension like `[f(x) for x in range(1_000_000)]` evaluates `f(x)` for all 1 million elements upfront and stores all results in memory simultaneously. A generator expression `(f(x) for x in range(1_000_000))` computes one value at a time and yields it to the caller, discarding it before computing the next. For a 100 GB CSV file, a generator reads one line (or one batch) at a time, keeping peak memory at O(batch_size) rather than O(file_size). The trade-off: a generator can only be iterated once — you can't index it or measure its length without consuming it.

---

**Q9: REST vs GraphQL — when would you choose GraphQL for a DE ingestion pipeline?**

I'd choose GraphQL when the source API has a very wide schema (50+ fields per entity) but I only need a small subset per ingest run. With REST I'd over-fetch all fields and discard most of them after deserialisation. GraphQL lets me specify exactly the 5 fields I need — less network transfer, less parsing. I'd also choose it when I need to join data from multiple entities in a single request (using nested queries) to reduce round trips. I'd stick with REST when: the API supports it well, the payload is small enough that over-fetching doesn't matter, or I need HTTP caching (GraphQL POSTs don't cache natively).

---

**Q10: How does gRPC differ from REST in a high-throughput internal pipeline?**

gRPC uses Protocol Buffers (binary serialisation) over HTTP/2 with multiplexed streams and header compression. Compared to REST+JSON: smaller payloads (protobuf fields are binary-encoded with integer tags instead of string keys), lower serialisation/deserialisation overhead, and native support for streaming (server streaming, bidirectional). In a high-throughput internal pipeline — e.g., a real-time scoring service processing 50k events/second — gRPC's binary encoding and HTTP/2 multiplexing reduce per-message overhead significantly. The cost: tooling is more complex (`.proto` files, code generation, not human-readable), so for external-facing or low-frequency APIs, REST is usually the better choice.

---

## 7. DE Coding Problems — Common Loop Questions

**Tier 1.** The DE coding round is lighter on hard algorithms than SDE and heavier on **data manipulation + correctness**. These three are the ones missing from the rest of this doc; the streaming/generator (§2.3), rate-limit (§3.5), and concurrency (§5) versions are already covered above. For each: state the approach, mention the scaling/edge cases, then code.

### 7.1 Flatten Arbitrarily Nested JSON

**Prompt:** flatten a nested JSON object into flat rows / a single-level dict (dotted keys). Handle missing/ragged fields and lists.

**Approach:** recursion. Build a compound key as you descend; recurse on dicts, index into lists. Decide up front how to treat lists — *index them* (`tags.0`, `tags.1`) or *explode* them into multiple rows (the DE-relevant choice when each list element should become its own record).

```python
def flatten(obj, parent_key="", sep="."):
    """Flatten a nested dict/list into a single-level dict with dotted keys.
    Lists are indexed (tags.0, tags.1). Missing keys simply don't appear."""
    items = {}
    if isinstance(obj, dict):
        for k, v in obj.items():
            new_key = f"{parent_key}{sep}{k}" if parent_key else k
            items.update(flatten(v, new_key, sep))
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            new_key = f"{parent_key}{sep}{i}" if parent_key else str(i)
            items.update(flatten(v, new_key, sep))
    else:
        items[parent_key] = obj          # leaf (scalar or None)
    return items

record = {
    "user": {"id": 7, "name": "Bharath"},
    "events": [{"type": "click"}, {"type": "view"}],
    "meta": {"tags": ["a", "b"], "active": True},
}
# {'user.id': 7, 'user.name': 'Bharath', 'events.0.type': 'click',
#  'events.1.type': 'view', 'meta.tags.0': 'a', 'meta.tags.1': 'b', 'meta.active': True}
```

**The "explode a list into rows" variant** (more DE-relevant — one row per event, ragged fields tolerated):

```python
def explode_rows(records, list_key):
    """One output row per element of records[i][list_key], merged with the
    top-level scalar fields. Missing list_key -> a single row with no event."""
    for rec in records:
        base = {k: v for k, v in rec.items() if not isinstance(v, (dict, list))}
        children = rec.get(list_key) or [{}]      # ragged: missing -> one empty child
        for child in children:
            row = dict(base)
            row.update(flatten(child, parent_key=list_key))
            yield row                              # generator: streams, no full-list build
```

**Talk about:** recursion depth (use an explicit stack if JSON can be pathologically deep → `RecursionError`); ragged/missing fields handled by `.get()` returning `None` rather than `KeyError`; for huge files, combine with the §2.3 generator pattern so you never hold it all in memory; schema drift — new nested keys just appear as new flat columns. In Spark this is `explode()` + `select("col.*")`; the interviewer wants to see you can do it by hand.

### 7.2 Top-K Frequent Elements (heap + count-min sketch)

**Prompt:** find the K most frequent elements in a (possibly streaming) sequence.

**Exact, in-memory — `Counter` + heap.** Count everything, then keep the K largest with a **min-heap of size K** so you don't sort the whole frequency map.

```python
from collections import Counter
import heapq

def top_k(items, k):
    counts = Counter(items)                 # O(n) count
    return heapq.nlargest(k, counts.items(), key=lambda kv: kv[1])
    # nlargest with a size-k heap is O(n log k), beats sorting all (O(n log n))
```

- `Counter(items).most_common(k)` is the one-liner, but **say the complexity**: building counts is O(n) space/time; `most_common(k)` / `nlargest` keeps a **size-K heap → O(n log k)**, better than sorting all distinct values when K ≪ distinct count.
- **Streaming, exact** — same idea, update the `Counter` per event; the heap is only materialized when asked.

**Approximate, unbounded stream — count-min sketch (the bonus answer).** When distinct elements are too many to hold an exact `Counter` (billions of keys, fixed memory), use a **count-min sketch**: a small 2-D array of counters with `d` hash functions; increment one cell per hash row; estimate a key's count as the **min** across its `d` cells (min reduces collision over-counting). Pair with a heap of the top-K seen so far ("heavy hitters").

```python
class CountMinSketch:
    def __init__(self, width=2000, depth=5):
        self.width, self.depth = width, depth
        self.table = [[0] * width for _ in range(depth)]
        self.seeds = list(range(depth))

    def _cells(self, key):
        for r, seed in enumerate(self.seeds):
            yield r, (hash((seed, key)) % self.width)

    def add(self, key, count=1):
        for r, c in self._cells(key):
            self.table[r][c] += count

    def estimate(self, key):
        return min(self.table[r][c] for r, c in self._cells(key))  # min = least collision-inflated
```

- **Tradeoff to state:** count-min is **fixed memory** and **never under-counts**, but can **over-estimate** on hash collisions (it's a probabilistic upper bound). Use it when exact counts are infeasible and slight over-count is acceptable (trending topics, heavy hitters, approximate analytics). Cousins: **HyperLogLog** for distinct-count (cardinality), **Bloom filter** for set membership — name these to show breadth.

### 7.3 Manual Join — Hash Join vs Sort-Merge

**Prompt:** join two datasets **without a library** (no pandas/SQL). Discuss hash join vs sort-merge and when each wins. This is the in-Python version of the Spark join-strategy knowledge in [07](07_spark_internals.md).

**Hash join** — build a hash map on the **smaller** side, probe with the larger. O(n + m), needs the build side to fit in memory.

```python
from collections import defaultdict

def hash_join(left, right, left_key, right_key):
    """Inner join. Build a multimap on the smaller side, probe with the other."""
    build, probe, bk, pk, build_is_left = (
        (right, left, right_key, left_key, False)
        if len(right) <= len(left)
        else (left, right, left_key, right_key, True)
    )
    index = defaultdict(list)
    for row in build:                       # BUILD phase
        index[row[bk]].append(row)
    for prow in probe:                      # PROBE phase
        for brow in index.get(prow[pk], ()):
            yield ({**brow, **prow} if build_is_left else {**prow, **brow})
```

**Sort-merge join** — sort both sides by key, then walk two pointers. O(n log n + m log m), but **no in-memory hash table** and the inputs may already be sorted.

```python
def sort_merge_join(left, right, left_key, right_key):
    L = sorted(left, key=lambda r: r[left_key])
    R = sorted(right, key=lambda r: r[right_key])
    i = j = 0
    while i < len(L) and j < len(R):
        lk, rk = L[i][left_key], R[j][right_key]
        if lk < rk:   i += 1
        elif lk > rk: j += 1
        else:                               # keys equal — emit the full cartesian of the matching run
            j_end = j
            while j_end < len(R) and R[j_end][right_key] == lk:
                j_end += 1
            for jj in range(j, j_end):
                yield {**L[i], **R[jj]}
            i += 1
```

**When each wins (the discussion they want):**

| | Hash join | Sort-merge join |
|---|---|---|
| Cost | O(n + m) | O(n log n + m log m) |
| Memory | Build side must fit in memory | Streams if inputs pre-sorted; else sort spills to disk |
| Best when | One side is **small** (fits in memory) — the common case | Both sides **large**, or already **sorted** by the join key, or memory-constrained |
| Spark analog | Broadcast hash join / shuffle hash join | Sort-merge join (Spark's default for two big tables) |

> **One-liner:** *"Default to a hash join — build on the smaller side, O(n+m). Switch to sort-merge when both sides are too big to hash in memory or are already sorted on the key, which is exactly why Spark broadcasts a small dimension but sort-merges two large facts."*
