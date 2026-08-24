# Python DSA Drills — Solutions Log

Cold attempts against [doc 05](../../docs/05_python_dsa_questions.md). Same loop as SQL/practice drills:
write → run → grade honestly → force the failing case. My attempts + refined versions + lessons.

---

## E1 · Two Sum   — ✅ correct first pass, optimal

```python
def two_sum(nums, target):
    avl = {}
    for i in range(len(nums)):
        if target - nums[i] in avl:
            return [avl[target - nums[i]], i]
        avl[nums[i]] = i
    return None
```
O(n) / O(n). Key detail done right: **check-before-insert**, so `[3,3]→6` works and no index
pairs with itself. Passed dup-values, no-solution, and zeroes cases.
Style nit only: `enumerate(nums)` over `range(0, len(nums))`.

---

## E2 · Valid Anagram   — ✅ correct first pass

```python
def get_fm(inp):
    res = {}
    for i in inp:                 # list() was unnecessary
        res[i] = res.get(i, 0) + 1
    return res

def is_anagram(s, t):
    return get_fm(s) == get_fm(t)
```
Freq-map compare. O(n)/O(k). Beats a set-based approach on the counts case (`"aacc"` vs `"ccac"` → False).
Interview one-liners: `Counter(s) == Counter(t)` (same thing, built in), or `sorted(s)==sorted(t)`
(simpler but O(n log n) — state the tradeoff).

---

## E3 · Contains Duplicate   — ✅ correct first pass

```python
def contains_duplicate(nums):
    visited = set()
    for i in nums:
        if i in visited:
            return True
        visited.add(i)
    return False
```
O(n)/O(n). Chose the **early-exit** version over the one-liner `len(set(nums)) != len(nums)` —
better because it bails on the first dup instead of always materializing/scanning the whole array.
Good tradeoff to voice.

---

## E4 · Group by key   — 🐞 caught the `append` returns None gotcha

My attempt reassigned the list to `append`'s return value:
```python
x = res[k].append(v)   # append mutates in place but RETURNS None
res[k] = x             # ...so this overwrites the good list with None
```
Live output showed the list flipping to `None` the moment a key repeated. **Lesson: the mutating
list methods (`append`/`extend`/`sort`/`reverse`) all return `None`.** Never `x = lst.sort()`.

Fix — just mutate, don't reassign. Idiomatic DE version uses `defaultdict(list)`:
```python
from collections import defaultdict
def group_by_key(pairs):
    res = defaultdict(list)
    for k, v in pairs:        # unpack, don't index i[0]/i[1]
        res[k].append(v)
    return dict(res)
```
O(n). This grouping pattern recurs everywhere (sessionize, top-N-per-group).

---

## E5 · Most frequent element   — 🐞 max-tracking gated behind count ≥ 2

My attempt tracked the max *inside* the `if i in res` (already-seen) branch, so an element seen
**exactly once** never got to be `max_val`. Forced failures: `[5]→0` and `["a","b","c"]→0`
(returned a dummy `0` that wasn't even in the list). Overcomplicated by interleaving build + scan.

Fix — build the full freq map, THEN scan once:
```python
def most_frequent(nums):
    if not nums:
        return None
    freq = {}
    for x in nums:
        freq[x] = freq.get(x, 0) + 1
    return max(freq, key=freq.get)     # dict key with the largest value
```
Memorize **`max(freq, key=freq.get)`**. One-liner: `Counter(nums).most_common(1)[0][0]`.
Lesson: **don't interleave building the aggregate with reading it** — separate phases kills a class of bug.
(Also fixed inline as a single-pass version; nit: `if res[i] > max_ctr` beats `if max_ctr != max(max_ctr,res[i])`.)

---

## E6 · Valid Parentheses   — 🐞 unguarded peek on empty stack (crash)

Matching logic was correct, but `q[-1]` was read before checking the stack was non-empty →
`IndexError` on `")"` / `"]"` (string starting with a closer). **Lesson: always check the stack
isn't empty before peek/pop.** Crashing reads worse than a wrong bool.

Idiomatic dict-based fix (closer → opener map, empty-check folded in):
```python
def is_valid(s):
    pairs = {')': '(', ']': '[', '}': '{'}
    stack = []
    for ch in s:
        if ch in pairs:                                   # closer
            if not stack or stack.pop() != pairs[ch]:     # short-circuits empty
                return False
        else:                                             # opener
            stack.append(ch)
    return not stack
```
Plain `list` is a fine stack (`append`/`pop`); `deque` not needed. O(n)/O(n).

**Iteration trail (durable lesson):**
1. `q[-1]` peek → **crash** (IndexError) on `")"`.
2. `elif len(q) > 0:` → **false positive**: a stray closer with empty stack fell through both
   branches, never returned False, string ended empty → wrongly `True` (`")"`, `"())"`, `"()]"`).
3. Correct: dedicated `if len(q) == 0: return False` at top of the closer branch.

**Takeaway: a closer with an empty stack is not an error to *avoid* — it's an invalid string to
*reject*.** My own final version (passes all incl. `""`):
```python
else:                       # closer
    if len(q) == 0:
        return False
    if   i == ')' and q[-1] == '(': q.pop()
    elif i == ']' and q[-1] == '[': q.pop()
    elif i == '}' and q[-1] == '{': q.pop()
    else:
        return False
```

---

## E7 · Merge two sorted arrays   — ✅ correct first pass, optimal

```python
def merge(a, b):
    i = j = 0
    res = []
    while i < len(a) and j < len(b):
        if a[i] <= b[j]:      # <= keeps it stable
            res.append(a[i]); i += 1
        else:
            res.append(b[j]); j += 1
    res.extend(a[i:])         # guards unnecessary: one slice is [] anyway
    res.extend(b[j:])
    return res
```
Textbook two-pointer merge. **O(n+m)/O(n+m) — optimal.** Simplification: drop the
`if i != alen` guards (slicing past end gives `[]`).
Alternatives to voice: `sorted(a+b)` is O((n+m)log(n+m)) (wastes the pre-sort);
**`heapq.merge(a,b)`** is stdlib, O(n+m), lazy iterator — generalizes to Merge K (MH1) and to
merging sorted files/streams too big for memory.

---

## E8 · Running total   — ✅ passes all; watch in-place mutation

My attempt (passes 5/5):
```python
def running_total(nums):
    for i in range(1, len(nums)):
        nums[i] = nums[i] + nums[i-1]
    return nums
```
**Caveat (tradeoff, not a bug): mutates the caller's list in place.** Verified the caller's
original `[1,2,3,4]` became `[1,3,6,10]`. Say it out loud in an interview; build a new list if
the caller needs the original.

Correct intuition that a plain comprehension/`map` can't do this — each output depends on the
**previous output** (running carry), which those compute independently.

Better / idiomatic — `itertools.accumulate` (O(n), no mutation):
```python
from itertools import accumulate
def running_total(nums):
    return list(accumulate(nums))
```
`accumulate(nums, operator.mul)` → running product; `accumulate(nums, max)` → running max.
Non-mutating manual version: keep `s=0`, append `s+=x`. (Walrus comprehension `[s:=s+x for x in nums]`
works but is clever-ugly — avoid.)

---

## E9 · First unique character   — ✅ passes all, but over-built

My attempt stored `(count, first_index)` per char and `min`'d the indices of count-1 chars.
Correct, O(n), passed 7/7 (incl. unique-in-middle, unique-last, empty, single). The index +
`min` is a **defensive** choice — doesn't rely on dict ordering.

Better / Python-idiomatic — **dicts preserve insertion order (3.7+), so no index bookkeeping**:
```python
from collections import Counter
def first_unique(s):
    freq = Counter(s)
    for ch in s:              # original order; first count-1 hit IS the leftmost
        if freq[ch] == 1:
            return ch
    return None
```
Lesson: **"first occurrence" often needs no stored index in Python** — just count, then rescan
the string in order. Avoids the tuple rebuild + double `.get` + `min` sweep. Same O(n).

---

## E10 · Move zeroes   — 🐞 guard gated the write-pointer advance

My `if i != 0 and idx != zidx:` used `idx != zidx` to skip a self-swap, but it also skipped
`zidx += 1`. So a non-zero already in place (`idx==zidx`) left the write pointer behind → corrupt.
Tell-tale forced failure: **`[1,2,3]` (no zeroes) → `[2,3,1]`.**

Fix — advance `zidx` for EVERY non-zero; the `idx != zidx` check guards only the swap:
```python
def move_zeroes(nums):
    zidx = 0                       # where the next non-zero belongs
    for idx, i in enumerate(nums):
        if i != 0:
            if idx != zidx:        # optional: skip self-swap
                nums[idx], nums[zidx] = nums[zidx], nums[idx]
            zidx += 1              # ALWAYS advance on a non-zero
    return nums
```
Two-pointer in place, O(n)/O(1), order-preserving. **Rule: the write pointer advances once per
accepted element unconditionally; the self-swap check is a separate optimization that must never
gate it.**

**Took 6 iterations — trail of dead ends (all instructive):**
1. `idx != zidx` gated the `zidx += 1` → non-zero already in place stranded the pointer.
2. `zidx = None` + `zidx is not None` guard → deadlock, block gated on state only it produces.
3. `elif i == 0: zidx = idx` → reset to *latest* zero, orphaned earlier zeros on a run.
4. `change` flag but `zidx += 1` only on non-zero-with-change → leading non-zeros (before any
   zero) didn't advance the pointer.
5. `zidx += 1` on *every* element → `zidx == idx` always, so `idx != zidx` never fires.
6. ✅ `zidx += 1` **inside `if i != 0`** → advance only when placing a non-zero.

Final (the `change` flag is redundant — `idx != zidx` alone suffices, since before the first
zero idx and zidx advance together):
```python
def move_zeroes(nums):
    zidx = 0
    for idx, i in enumerate(nums):
        if i != 0:
            if idx != zidx:
                nums[idx], nums[zidx] = nums[zidx], nums[idx]
            zidx += 1
    return nums
```
**The one durable rule: the write pointer advances only when you place an accepted element** —
same pattern powers E11 (dedup sorted array in place).

---

## E11 · Remove duplicates from sorted array   — ✅ correct first pass, optimal

My attempt (6/6): `w` starts at 1, tracked last value in `val`, swapped forward when a new
distinct value appeared. Correct write-pointer carryover from E10. O(n)/O(1).

Refinements (polish, not fixes):
```python
def remove_duplicates(nums):
    if not nums:
        return 0                       # a length is 0, never None (nums[:None] = whole list, a bug)
    w = 1
    for i in range(1, len(nums)):
        if nums[i] != nums[w-1]:       # compare to last KEPT element — drops the `val` tracker
            nums[w] = nums[i]          # OVERWRITE, not swap: we're discarding the dup anyway
            w += 1
    return w
```
- **Overwrite beats swap when discarding** — no need to preserve the duplicate, so drop the swap
  and the `if i != w` guard.
- **Compare to `nums[w-1]`** (last kept) instead of a separate `val` variable.
- **Return 0 for empty**, not None.

---

## E12 · Array intersection   — ✅ optimal one-liner, first pass

```python
def intersection(a, b):
    return list(set(a) & set(b))     # or set(a).intersection(b)
```
O(n+m). "Distinct" is free — sets dedup. `&` needs both sides to be sets; `.intersection()` takes
any iterable so `set(a).intersection(b)` skips one `set()`. Flag out loud: result order is
**arbitrary** (sets unordered) — wrap in `sorted(...)` if order matters.

---

## E13 · Best time to buy/sell stock   — ✅ found O(n) after a nudge, optimal

My attempt (8/8, incl. `[2,4,1,7]→6` and multi-dip `[2,1,2,0,1]→1`): two pointers, buy `i` and
sell `j`; `if prices[j] <= prices[i]: i = j` slides buy to any cheaper day, else update `val`.
Correct O(n) — it's "track cheapest-so-far" expressed as an index.

Insight: **brute force is O(n²) (all pairs); O(n) works because if you sell today, the best buy is
the cheapest price seen so far.** Canonical form tracks the min as a *value* (one loop, no pointers):
```python
def max_profit(prices):
    min_price = float('inf')
    profit = 0
    for p in prices:
        min_price = min(min_price, p)        # cheapest buy so far
        profit    = max(profit, p - min_price) # best if we sell today
    return profit
```

---

## E14 · Valid palindrome   — ✅ space-optimal, first pass

My attempt (9/9, incl. `"0P"→False` and all-punct `".,"→True`): two pointers from both ends,
skip non-alnum in place, `.lower()` compare. **O(n) time, O(1) space — the strong answer.**
```python
def is_palindrome(s):
    i, j = 0, len(s)-1
    while i <= j:
        if not s[i].isalnum(): i += 1; continue
        if not s[j].isalnum(): j -= 1; continue
        if s[i].lower() != s[j].lower(): return False
        i += 1; j -= 1
    return True
```
Simpler-to-write but O(n)-space alternative — clean then compare to reverse:
`cleaned = [c.lower() for c in s if c.isalnum()]; return cleaned == cleaned[::-1]`.
Interview move: mention both, pick two-pointer for O(1) space.

---

## E15 · Missing number   — ✅ right formula, one type wart (float vs int)

My attempt (6/6 on value): `n*(n+1)/2 - sum(a)`, with `n = len(a)`. Formula and subtraction order
both correct. **But `/ 2` returned a float (`2.0`) — compares equal but the type is wrong.**
Fix: integer division `//` (product of consecutive ints is always even, so exact):
```python
def missing(a):
    n = len(a)
    return n * (n + 1) // 2 - sum(a)     # // → int; don't shadow builtin `sum` for the var
```
Alternative O(n)/O(1) — **XOR** (no overflow concern): `x=len(a); for i,v in enumerate(a): x ^= i^v; return x`
(present numbers cancel with their index, missing one survives).
Nits: don't name a var `sum` (shadows builtin); `total = sum(a)` replaces the loop.

---

### Easy tier (E1–E15) — DONE ✅
15/15 attempted. Clean first-pass: E1,E2,E3,E7,E12,E13,E14. Bugs caught & fixed live:
E4 (append→None), E5 (max gated behind count≥2), E6 (empty-stack peek/skip, 3 iters),
E10 (write-pointer invariant, 6 iters — biggest lesson), E15 (float vs int).
Recurring themes: **write-pointer advances only on accepted element** · **don't interleave build+read** ·
**guard empty stack before peek** · **`/` vs `//` return type** · dicts preserve insertion order.

---

## M1 · Top K Frequent Elements   — ✅ correct first pass (O(n log n)); know the faster ones

My attempt (5/5): freq map → `sorted(mp.items(), key=lambda x:x[1], reverse=True)` → take first k.
Correct, **O(n log n)** (sort dominates). This is fine, but M1's whole point is "can you beat sorting?"

Progression to voice:
- **Heap — O(n log k)** (best when k << n): `heapq.nlargest(k, Counter(nums).keys(), key=Counter(nums).get)`.
- **Bucket sort — O(n)** (optimal): frequency is bounded by n, so bucket by freq (array size n+1),
  walk from high freq down, collect until k.
```python
def top_k_frequent(nums, k):
    mp = Counter(nums)
    buckets = [[] for _ in range(len(nums) + 1)]   # index = frequency
    for num, freq in mp.items():
        buckets[freq].append(num)
    res = []
    for freq in range(len(buckets) - 1, 0, -1):
        for num in buckets[freq]:
            res.append(num)
            if len(res) == k:
                return res
```
Interview move: write the sort first, then name heap (O(n log k)) + bucket (O(n)). Robustness nit:
sort version `IndexError`s if k > distinct count (problem guarantees it won't).

---

## M2 · Group Anagrams   — 🐞 code dropped counts (Counter iterates KEYS), but design was all mine

Strong **approach discussion before coding** (the right interview habit):
- Rejected **ordinal sum** — lossy, collides (`"abc"`=`"aad"`=294).
- Rejected **sort-the-string** key `"".join(sorted(s))` — O(L log L), one 10k-char string dominates.
- Landed on **paired char+count key** `a1b2` / `(('a',2),('b',1))` — O(L) to build, ~26 items to sort.
- Caught that a `Counter`/`dict` is **unhashable** → must freeze to a tuple/str.
- Caught the collision from mixing keys+values in one bag (`"aab"` vs `"abb"`) → keep char glued to count.

Code bug (3 tries, one miss): `sorted(Counter(i))` iterates a Counter → yields **keys only**, counts
dropped → `aab`/`abb` collided again. `str()`-wrapping it didn't help. Fix = **`.items()`**.

Tight final (use the hashable tuple directly, `defaultdict` kills the if/else):
```python
from collections import Counter, defaultdict
def group_anagrams(strs):
    mp = defaultdict(list)
    for s in strs:
        key = tuple(sorted(Counter(s).items()))   # already hashable
        mp[key].append(s)
    return list(mp.values())
```
**Complexity payoff:** count-tuple key = **O(N·L)**; naive `"".join(sorted(s))` = O(N·L log L).
Name both in interview; count key wins on long strings.
Lessons: **iterating a dict/Counter gives keys — use `.items()` for pairs** · a hashable tuple can be
the dict key directly, no hand-built string · approach-first discussion caught 3 bugs before coding.

---

## M3 · Longest Substring Without Repeating Chars   — 🐞 map update trapped in `else` (stale index)

Sliding window, char→latest-index map. **Approach fully reasoned before coding** (great habit):
- Window `[i, j]`; on a repeat, jump `i = prev_index + 1`.
- **Guard `i` against regression:** `i = max(i, prev+1)` — a stale duplicate *outside* the window
  (stored index < i) must NOT move `i` back. Caught via `"abba"` (else → 3, wrong).
- Update `res` **every** iteration, not just on duplicates — else all-unique strings (`"abc"`) return 0.

Code bug: `mp[s[j]] = j` was inside the `else` (new-char-only) branch → a char's index **froze** on
first sight, so repeats read a stale value and `i` stopped advancing. Forced failure: **`"bbbbb"` → 4**
(should be 1), `"dvdd"` → 3 (should be 2). **Fix: record the latest index on EVERY iteration.**

Corrected (O(n) time, O(min(n,alphabet)) space — optimal):
```python
def length_of_longest_substring(s):
    i = 0
    mp = {}
    res = 0
    for j in range(len(s)):
        if s[j] in mp and mp[s[j]] >= i:   # duplicate INSIDE window
            i = mp[s[j]] + 1               # jump past it (mp[...]>=i also prevents regression)
        mp[s[j]] = j                       # ALWAYS record latest index  <-- the fix
        res = max(res, j - i + 1)
    return res
```
Lessons: **the map must always hold the LATEST index — update it unconditionally** · fold the
window-membership check `mp[s[j]] >= i` into the jump condition (ignores stale out-of-window dups,
prevents `i` regressing) · sliding window = `for j` scans, `i` dragged along inside.

---
## M4 · Product of Array Except Self   — ✅ correct first pass (O(n) time / O(n) space)

Prompt: return `out[i]` = product of all elements **except** `nums[i]`, **no division**.

Key insight (needed a nudge on this): `out[i] = (product left of i) × (product right of i)`.
Build both in single passes — left→right and right→left.

Bharath's version: built **inclusive** prefix/suffix arrays (`left[i]` = prod nums[0..i],
`right[i]` = prod nums[i..end]), then looked up `left[i-1] * right[i+1]` with `i-1<0`/`i+1>=n`
guards defaulting to 1. Correct — passed `[1,2,3,4]`, `[-1,1,0,-3,3]`, single-element, two-element.

Two refinements (neither a bug):
- **Exclusive** prefix/suffix avoids the index guards: `left[i]` = prod strictly before `i`
  (so `left[0]=1`), `out[i] = left[i]*right[i]` — no fences.
- **O(1) extra space** follow-up (interviewers push for this): write left-products into `out`
  itself, then one right-to-left sweep with a single running `r`:
```python
def product_except_self(nums):
    n = len(nums)
    out = [1] * n
    for i in range(1, n):
        out[i] = out[i-1] * nums[i-1]
    r = 1
    for i in range(n-1, -1, -1):
        out[i] *= r
        r *= nums[i]
    return out
```
Lessons: think **left-product × right-product**, each in one pass · exclusive prefixes kill the
index guards · output array doesn't count toward space → O(1)-extra is reachable with a running var.

---
## M5 · Merge Intervals   — ✅ correct first pass (O(n log n), optimal)

Prompt: merge all overlapping `[start,end]` intervals; touching (`end == next start`) counts as overlap.

Approach (all his): sort by start, keep a running `cur_interval`, extend `cur[1] = max(cur[1], nxt[1])`
while `cur[1] >= nxt[0]`, else push `cur` and start fresh. Push the last one after the loop.
Passed: basic, touching, fully-contained, unsorted, 3-way chain merge. **O(n log n)** — optimal
(can't merge without the sorted order; sorting is the floor).

Side-effect caught: `cur_interval = sort[i]` then mutating `cur_interval[1]` writes back into the
**caller's inner lists** — `sorted()` is a *shallow* copy (new outer list, shared inner lists).
Fix: disconnect once at the top with a deep-ish copy of the inners:
```python
sort = sorted((list(x) for x in intervals), key=lambda x: x[0])
```

Copy semantics (his follow-up q):
- `list(x)` / `x[:]` / `copy.copy(x)` — shallow, new outer, shared element refs. **Sufficient when
  leaves are immutable** (int/str/tuple) — nothing mutable below to alias. Cheapest.
- `copy.deepcopy(x)` — recursively clones every level. Needed only when **mutable objects are nested
  inside** (lists/dicts you'll mutate). Overkill + slower for a flat list of ints.
- Rule: immutable leaves → one shallow copy per mutated level; nested mutables → `deepcopy`.

Lessons: sort + running-merge is the interval template · `sorted()` shallow-copies → don't mutate
shared inner lists · match copy depth to leaf mutability (`list()` for int leaves, `deepcopy` for nested).

---
## M6 · Subarray Sum Equals K   — ❌ wrong approach (sliding window); learned prefix-sum + hashmap

Prompt: count contiguous subarrays summing to exactly `k`; **negatives & zeros allowed**.

Bharath reached for a **sliding window** (two pointers, shrink-left when sum > k). Failed 4/7 vs a
brute-force oracle — `[1,-1,0]/0`→got 0 exp 3, `[1,2,1,2,1]/3`→got 1 exp 4, `[3,4,7,2,-3,1,4,2]/7`→
got 1 exp 4, `[0,0,0]/0`→got 4 exp 6.

**Two reasons the window can't work (both worth remembering):**
1. Even **all-positive** `[1,2,1,2,1]` fails: a single i/j window tracks one span at a time and
   destroys earlier windows as `j` advances → never counts **overlapping** windows. "Count ALL
   subarrays" ≠ what a two-pointer window does.
2. With **negatives**, "sum too big → shrink left" is invalid: removing a left element no longer
   monotonically lowers the sum (a `-3` means extending can *decrease* sum). No monotonic slide.
   → Sliding window is only valid for all-positive "smallest/largest window" problems.

**Right technique — prefix sum + count hashmap (O(n)/O(n)):** subarray (i..j) sums to k ⟺
`prefix[j] - prefix[i-1] == k` ⟺ `prefix[i-1] == prefix[j] - k`. Scan, and at each j add the number
of earlier prefixes equal to `prefix - k`.
```python
from collections import defaultdict
def subarray_sum(nums, k):
    count = prefix = 0
    seen = defaultdict(int)
    seen[0] = 1                     # empty prefix → lets subarrays starting at idx 0 count
    for x in nums:
        prefix += x
        count += seen[prefix - k]   # LOOK UP before inserting
        seen[prefix] += 1
    return count
```
9/9 vs oracle. **Two interview trap-spots:** `seen[0]=1` seed (subarray == whole prefix) and
**lookup-before-insert** order (insert-first lets a zero-length window self-match when k=0).

Lessons: **count-subarrays-sum-k (negatives) = prefix-sum + hashmap, never sliding window** ·
sliding window needs monotonic sum (all-positive) · overlaps mean a single window can't count them ·
remember the `seen[0]=1` seed + lookup-then-insert order.

---
### M6 follow-up · return the subarrays, not just the count

Swap the count-hashmap for a **list of indices per prefix value**; reconstruct span as `nums[p+1:j+1]`.
```python
from collections import defaultdict
def subarray_sum_lists(nums, k):
    result, prefix = [], 0
    seen = defaultdict(list)
    seen[0] = [-1]                       # virtual index before array (was seen[0]=1)
    for j, x in enumerate(nums):
        prefix += x
        for p in seen[prefix - k]:
            result.append(nums[p+1 : j+1])
        seen[prefix].append(j)
    return result
```
**Complexity caveat (interview trade-off):** counting is O(n), but *materializing* subarrays is
**O(n + S)** where S = total output size — unbounded by n. Worst case `[0]*n, k=0` → O(n²) matches ×
O(n) copy = **O(n³)**. If caller only needs to report them, return **index pairs `(p+1, j)`** →
O(n + #matches), slice lazily. General pattern: **count → store counts; enumerate → store indices.**

---
## M7 · Sessionize Events   — 🐞 `cur=0` seed → phantom first split; fixed to `cur=timestamps[0]`

Prompt: sorted timestamps (sec); a gap **> 1800** starts a new session; return session count.
`[]`→0, `[100]`→1, gap of exactly 1800 does NOT split (`>` not `>=`).

Approach (all his, clean): single pass, `cnt` splits + `+1` for the last session.
```python
def count_sessions(timestamps):
    if not timestamps: return 0
    cnt, cur = 0, timestamps[0]        # <-- seed with first ts, NOT 0
    for i in timestamps:
        if i - cur > 1800: cnt += 1
        cur = i
    return cnt + 1
```
Bug (v1): seeded `cur = 0`, so the first event compared `ts[0] - 0`; if `ts[0] > 1800` it counted a
**phantom split with no prior event**. Forced failures: `[5000]`→2 (exp 1), `[2000,2100]`→2 (exp 1).
Earlier asserts hid it (first ts always ≤1800), but real epoch timestamps are huge → would break in
prod. **Fix: seed `cur = timestamps[0]`** so first iteration's gap is 0.

**O(n) time, O(1) space — optimal.** Boundary to verbalize: exactly-1800 gap does NOT split (`>`).
Lessons: **don't seed a "previous" sentinel that a real first value can exceed** — seed with the
first element itself · state the strict-vs-inclusive boundary (`>` vs `>=`) out loud.

---
## M8 · Kth Largest Element   — ✅ min-heap, first real heapq use (clean)

Prompt: kth largest in unsorted array; dups count by position (`[7,7,7],2`→7).

He **re-derived the data structure from scratch** (didn't know the name): "tree of k elements, root
is lowest, O(log k) insert" = a **min-heap**. Two things taught before he coded: (a) real `heapq` API
(module over a plain list, always min: `heappush`/`heappop`/`h[0]`/`heappushpop` — no size/type args,
no fixed-size heap; enforce size k yourself), (b) his `visited`-set dedup was a **bug** — kth-largest
counts dups, so `[7,7,7],2` must keep all three; drop the set.

Final (7/7 incl dups, k=1, k=n):
```python
import heapq
def find_kth_largest(nums, k):
    h = []
    for i in nums:
        if len(h) < k: heapq.heappush(h, i)   # (he used a cnt var; len(h) is cleaner)
        else: heapq.heappushpop(h, i)
    return h[0]                                 # root = kth largest
```
**O(n log k) time, O(k) space** — beats sort's O(n log n) when k≪n; streaming-friendly.
One-liner equiv: `heapq.nlargest(k, nums)[-1]`.

⏸️ **PARKED (2026-07-14), revisit after Medium tier done:**
1. **Heap internals** — built a from-scratch `MinHeap` (array-as-tree: parent `(i-1)//2`, children
   `2i+1/2i+2`; `_sift_up` on push, `_sift_down` on pop; O(log n) = one root-leaf path). Verified vs
   heapq. Draining a min-heap = heapsort. Noted heapq's C impl == `Lib/heapq.py` pure-Python fallback;
   `heapify` is O(n). Scratch file: scratchpad/myheap.py. He GETS this; just wants to revisit/drill.
2. **Quickselect** — NOT yet done. O(n) avg / O(n²) worst, O(1) extra, mutates input; partition +
   recurse into only the side holding position k. To teach when he returns.

---
