# 06 — Python DE Interview Drills (skim sheet)

> **Purpose:** the *data-shaped* Python that DE coding rounds actually ask — Counter/grouping, dedup,
> windows, parsing, generators — plus one algorithmic backstop (multi-source BFS). **Not** LeetCode-hard
> DP/graph. Each drill: **problem → approach → idiomatic code → why/complexity.** All snippets smoke-tested.
>
> **Reflex in the room:** reach for `collections` (`Counter`, `defaultdict`), `sorted(key=)`, comprehensions,
> and generators before hand-rolling loops. State time/space complexity unprompted — that's the senior tell.

---

## A · Counting & grouping (the biggest bucket)

### A1. Word / element frequency
**Q:** Count occurrences of each element.
```python
from collections import Counter

def word_count(words):
    return Counter(words)

# Counter({'a': 3, 'b': 2, 'c': 1})
```
**Why:** `Counter` is a dict subclass; O(n). `Counter(text.split())` for words. `.most_common()` returns sorted pairs.

### A2. Top-K most frequent
**Q:** Return the K most frequent elements.
```python
from collections import Counter

def top_k(items, k):
    return [x for x, _ in Counter(items).most_common(k)]

# top_k(['a','a','b','b','b','c'], 2) -> ['b', 'a']
```
**Why:** `most_common(k)` uses a heap internally → O(n log k). Beats sorting all n when k ≪ n.

### A3. Group records by a key
**Q:** Group a list of dicts by one field.
```python
from collections import defaultdict

def group_by(rows, key):
    out = defaultdict(list)
    for r in rows:
        out[r[key]].append(r)
    return dict(out)

# group_by([{'dept':'ENG','n':'Ava'},{'dept':'ENG','n':'Ben'},{'dept':'HR','n':'Gia'}], 'dept')
# -> {'ENG': [ {...Ava}, {...Ben} ], 'HR': [ {...Gia} ]}
```
**Why:** `defaultdict(list)` avoids the `if key not in d` dance. O(n). This is "GROUP BY without pandas."

### A4. Group-by-key aggregation (sum/avg per group)
**Q:** Total and average `amount` per `category`.
```python
from collections import defaultdict

def agg_by(rows):
    sums, counts = defaultdict(float), defaultdict(int)
    for r in rows:
        sums[r['cat']] += r['amt']
        counts[r['cat']] += 1
    return {c: {'total': sums[c], 'avg': sums[c] / counts[c]} for c in sums}

# agg_by([{'cat':'A','amt':10},{'cat':'A','amt':20},{'cat':'B','amt':5}])
# -> {'A': {'total':30.0,'avg':15.0}, 'B': {'total':5.0,'avg':5.0}}
```
**Why:** one pass, two accumulators. O(n). The classic "do a SQL aggregate in pure Python."

### A5. Group anagrams
**Q:** Group words that are anagrams of each other.
```python
from collections import defaultdict

def group_anagrams(words):
    out = defaultdict(list)
    for w in words:
        out[''.join(sorted(w))].append(w)   # sorted letters = canonical key
    return list(out.values())

# group_anagrams(['eat','tea','tan','ate','nat']) -> [['eat','tea','ate'], ['tan','nat']]
```
**Why:** sorted-letters signature as the bucket key. O(n·k log k) for k = word length.

---

## B · Dedup & ordering

### B1. Remove duplicates, preserve order
```python
def dedup(seq):
    seen = set()
    return [x for x in seq if not (x in seen or seen.add(x))]

# dedup([3,1,3,2,1]) -> [3, 1, 2]
```
**Why:** `set.add` returns `None` (falsy), so the `or` adds-and-keeps on first sight. `dict.fromkeys(seq)` also works (insertion-ordered). O(n).

### B2. Keep the latest record per key (dedup by timestamp)
**Q:** One row per `id`, keeping the newest `ts`. (The pure-Python version of window `row_number()`.)
```python
def keep_latest(rows):
    latest = {}
    for r in rows:
        cur = latest.get(r['id'])
        if cur is None or r['ts'] > cur['ts']:
            latest[r['id']] = r
    return list(latest.values())

# keep_latest([{'id':1,'ts':'2026-01-01'},{'id':1,'ts':'2026-02-01'},{'id':2,'ts':'2026-01-15'}])
# -> [{'id':1,'ts':'2026-02-01'}, {'id':2,'ts':'2026-01-15'}]
```
**Why:** single pass, keep max per key. O(n). No sort needed. (Sort-then-take is O(n log n) — mention the one-pass improvement.)

### B3. First non-repeating character
```python
from collections import Counter

def first_unique(s):
    counts = Counter(s)
    for ch in s:                      # preserves original order
        if counts[ch] == 1:
            return ch
    return None

# first_unique('swiss') -> 'w'
```
**Why:** two passes, O(n). Count first, then scan in order for the first count-1.

---

## C · Windows & sequences

### C1. Two-sum (pairs summing to target)
```python
def two_sum(nums, target):
    seen = {}                         # value -> index
    for i, n in enumerate(nums):
        if target - n in seen:
            return [seen[target - n], i]
        seen[n] = i
    return None

# two_sum([2,7,11,15], 9) -> [0, 1]
```
**Why:** hashmap of complements, one pass O(n). The brute-force nested loop is O(n²) — don't.

### C2. Max sum of a fixed-size window
```python
def max_window_sum(nums, k):
    window = sum(nums[:k])
    best = window
    for i in range(k, len(nums)):
        window += nums[i] - nums[i - k]   # slide: add new, drop old
        best = max(best, window)
    return best

# max_window_sum([1,4,2,10,2,3,1,0,20], 4) -> 24   (winning window: 3+1+0+20)
```
**Why:** sliding window, O(n). Recompute-each-window is O(n·k).

### C3. Longest run of consecutive equal values
```python
def longest_run(seq):
    best = run = 0
    prev = object()
    for x in seq:
        run = run + 1 if x == prev else 1
        best = max(best, run)
        prev = x
    return best

# longest_run([1,1,2,2,2,3]) -> 3
```
**Why:** single pass counter that resets on change. O(n).

### C4. Sessionize events by a time gap
**Q:** Split one user's sorted event times into sessions; a gap > `timeout` starts a new session. (Gaps-and-islands in Python.)
```python
def sessionize(times, timeout=30):
    sessions, cur = [], []
    for t in sorted(times):
        if cur and t - cur[-1] > timeout:
            sessions.append(cur); cur = []
        cur.append(t)
    if cur:
        sessions.append(cur)
    return sessions

# sessionize([1, 5, 40, 42, 100]) with timeout=30 -> [[1,5],[40,42],[100]]
```
**Why:** sort then single sweep, compare to previous timestamp. O(n log n) for the sort.

### C5. Running / cumulative total
```python
from itertools import accumulate

def running_total(nums):
    return list(accumulate(nums))

# running_total([1,2,3,4]) -> [1, 3, 6, 10]
```
**Why:** `itertools.accumulate` is the built-in prefix-sum; O(n). Pass `func=` for running max/product.

---

## D · Parsing & generators (very DE-flavored)

### D1. Parse log lines without pandas
**Q:** Given `"2026-07-16 ERROR db timeout"` lines, count log levels.
```python
from collections import Counter

def count_levels(lines):
    return Counter(line.split()[1] for line in lines if line.strip())

# count_levels(['2026-07-16 ERROR x','2026-07-16 INFO y','2026-07-16 ERROR z'])
# -> Counter({'ERROR': 2, 'INFO': 1})
```
**Why:** generator expression into `Counter` — no intermediate list, streams. O(n).

### D2. Lazily read a huge file (generator)
**Q:** Process a file too big for memory.
```python
def read_lines(path):
    with open(path) as f:
        for line in f:            # file object streams line-by-line
            yield line.rstrip('\n')

# for line in read_lines('big.log'): process(line)   # constant memory
```
**Why:** `yield` → lazy, O(1) memory. This is *the* answer to "how would you handle a file bigger than RAM in Python."

### D3. Batch/chunk an iterable (generator)
**Q:** Yield fixed-size batches (e.g. for bulk API/DB writes).
```python
from itertools import islice

def chunked(iterable, size):
    it = iter(iterable)
    while batch := list(islice(it, size)):
        yield batch

# list(chunked(range(7), 3)) -> [[0,1,2],[3,4,5],[6]]
```
**Why:** `islice` pulls `size` items lazily; walrus `:=` stops at the empty batch. Constant memory. (Py 3.12+: `itertools.batched`.)

### D4. Flatten a nested dict
**Q:** `{'a':{'b':1,'c':{'d':2}}}` → `{'a.b':1, 'a.c.d':2}`.
```python
def flatten(d, prefix=''):
    out = {}
    for k, v in d.items():
        key = f'{prefix}{k}'
        if isinstance(v, dict):
            out.update(flatten(v, key + '.'))
        else:
            out[key] = v
    return out

# flatten({'a':{'b':1,'c':{'d':2}}}) -> {'a.b':1, 'a.c.d':2}
```
**Why:** recursion, dotted path prefix. Common JSON-ingest prep (pairs with doc 13).

### D5. Merge two sorted lists
```python
def merge_sorted(a, b):
    i = j = 0
    out = []
    while i < len(a) and j < len(b):
        if a[i] <= b[j]:
            out.append(a[i]); i += 1
        else:
            out.append(b[j]); j += 1
    out.extend(a[i:]); out.extend(b[j:])
    return out

# merge_sorted([1,3,5],[2,4,6]) -> [1,2,3,4,5,6]
```
**Why:** two-pointer merge (the merge step of mergesort), O(n+m). `heapq.merge(a,b)` is the built-in for many sorted inputs.

### D6. Merge overlapping intervals
```python
def merge_intervals(intervals):
    intervals.sort(key=lambda x: x[0])
    merged = [intervals[0]]
    for s, e in intervals[1:]:
        if s <= merged[-1][1]:                  # overlaps previous
            merged[-1][1] = max(merged[-1][1], e)
        else:
            merged.append([s, e])
    return merged

# merge_intervals([[1,3],[2,6],[8,10]]) -> [[1,6],[8,10]]
```
**Why:** sort by start, then sweep merging overlaps. O(n log n). Classic and DE-relevant (time-range coalescing).

---

## E · Algorithmic backstop (if they go LeetCode-y)

### E1. Multi-source BFS — "rotten oranges"
**Q:** Grid of `0` empty, `1` fresh, `2` rotten. Each minute rotten infects 4-adjacent fresh. Return minutes until none fresh, or `-1`.
```python
from collections import deque

def oranges_rotting(grid):
    rows, cols = len(grid), len(grid[0])
    q = deque()
    fresh = 0
    for r in range(rows):
        for c in range(cols):
            if grid[r][c] == 2:
                q.append((r, c))          # SEED ALL rotten cells at once
            elif grid[r][c] == 1:
                fresh += 1

    minutes = 0
    while q and fresh:
        for _ in range(len(q)):           # process one whole level (minute)
            r, c = q.popleft()
            for dr, dc in ((1,0),(-1,0),(0,1),(0,-1)):
                nr, nc = r + dr, c + dc
                if 0 <= nr < rows and 0 <= nc < cols and grid[nr][nc] == 1:
                    grid[nr][nc] = 2
                    fresh -= 1
                    q.append((nr, nc))
        minutes += 1
    return minutes if fresh == 0 else -1

# oranges_rotting([[2,1,1],[1,1,0],[0,1,1]]) -> 4
```
**Why:** the multi-source trick — **seed the queue with ALL rotten cells before starting**, then BFS level-by-level (each level = one minute). O(rows·cols). Same shape as "shortest path from many starts."

### E2. BFS vs DFS one-liner reminder
- **Queue (`deque.popleft`) = BFS** (level order). **Stack / recursion = DFS.** Array-as-tree children of `i`: `2i+1`, `2i+2`.

---

## F · Pythonic idioms cheat (MCQ "what prints?" bait)

```python
sorted(rows, key=lambda r: (-r['score'], r['name']))   # multi-key: score DESC, name ASC
{k: v for k, v in pairs}                                 # dict comprehension
[x for xs in nested for x in xs]                         # flatten one level
list(zip(a, b))                                          # pair up two lists
list(enumerate(seq, start=1))                            # index + value, 1-based
max(rows, key=lambda r: r['amt'])                        # argmax by field
d.get(k, default)                                        # safe lookup, no KeyError
a, *rest = [1,2,3,4]                                     # a=1, rest=[2,3,4]
```

**Gotchas they test:**
- **Mutable default arg:** `def f(x, acc=[])` — `acc` is shared across calls. Use `acc=None; acc = acc or []`.
- **Late-binding closures:** `[lambda: i for i in range(3)]` all return `2`. Fix: `lambda i=i: i`.
- `is` vs `==`: `is` = identity, `==` = value. Use `== ` for values, `is None` for None.
- `a[::-1]` reverses; `sorted()` is stable; `dict` preserves insertion order (3.7+).
- Integer division `//` floors toward −∞: `-7 // 2 == -4`.

---

## The interview meta (say/do these)

- **State complexity unprompted** after coding: "this is O(n) time, O(n) space."
- **Reach for `collections`/`itertools`** — using `Counter`/`defaultdict`/`accumulate` signals fluency.
- **One pass > sort** when you can (keep-latest, max-window) — call out the improvement.
- **Handle empties/nulls** — empty list, missing key, `None` — mention them even if the happy path is asked.
- **Generators for scale** — "if the file/stream is huge, I'd `yield` to keep memory O(1)."
