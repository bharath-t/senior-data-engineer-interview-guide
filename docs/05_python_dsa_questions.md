# 05 — Python DSA Question Bank (Senior/Lead DE)

**How to use this doc:** A **questions-only** practice sheet for the Round 5 coding interview ([doc 22 §8](22_interview_loop_l6.md)). Drill these cold in a plain editor — no solutions here on purpose. Where a problem is already worked elsewhere, it's cross-linked. Time yourself: ~15–20 min each for Easy/Medium, ~25–35 for Medium-Hard.

> **Difficulty calibration for L5/L6 DE (Amazon & general).** A senior/lead **Data Engineer** is **not** asked LeetCode-Hard pure-algorithm puzzles the way a senior SWE is (no hard DP, no advanced graph theory, no segment trees). What you *do* need:
> - **Fluency** on Easy + Medium — write them correctly and fast, talk through complexity.
> - Occasional **Medium-Hard (~7/10)** — usually a heap, sliding window, intervals, or a small design (LRU, rate limiter, streaming median).
> - The DE bias: **data manipulation, strings/parsing, frequency counting, hashmaps, two-pointers, intervals, heaps** — over abstract algorithmics. Correctness, edge cases, and clean code beat cleverness.
>
> The signal they want: you can turn a data problem into correct, efficient Python and reason about time/space — not that you memorized the hardest 5% of LeetCode.

**Pattern focus (study by these):** hashmap/frequency · two-pointers · sliding window · intervals/sweep · heap/top-K · stack · string/parsing · light recursion · occasional BFS/DFS + topological sort.

---

## Table of Contents

1. [Easy (fluency — write fast & correct)](#1-easy--fluency)
2. [Medium (the bread & butter of the round)](#2-medium--bread--butter)
3. [Medium-Hard (~7/10 — the occasional stretch)](#3-medium-hard-710--the-occasional-stretch)
4. [Pattern Index](#4-pattern-index)

---

## 1. Easy — Fluency

Write these without hesitation; they're warm-ups or phone-screen filler.

1. **Two Sum** — given an array of ints and a target, return the indices of the two numbers that add up to the target.
2. **Valid Anagram** — given two strings, return whether one is an anagram of the other.
3. **Contains Duplicate** — return whether any value appears at least twice in an array.
4. **Group by key** — given a list of `(key, value)` tuples (e.g. `(country, amount)`), return a dict mapping each key to the list of its values.
5. **Most frequent element** — return the element that appears most often in a list (ties: any).
6. **Valid Parentheses** — given a string of `()[]{}`, return whether brackets are balanced and correctly nested.
7. **Merge two sorted arrays** — merge two ascending arrays into one sorted array.
8. **Running total** — given a list of numbers, return the list of cumulative sums.
9. **First unique character** — return the first non-repeating character in a string (or `None`).
10. **Move zeroes** — move all zeroes in an array to the end **in place**, keeping the order of non-zeroes.
11. **Remove duplicates from sorted array** — dedup a sorted array in place, return the new length.
12. **Array intersection** — return the distinct elements common to two lists.
13. **Best time to buy/sell stock** — given daily prices, return the max profit from one buy then one sell.
14. **Valid palindrome** — return whether a string is a palindrome, ignoring case and non-alphanumeric chars.
15. **Missing number** — given `n` distinct numbers from `0..n`, find the one that's missing.

---

## 2. Medium — Bread & Butter

This is where most of the round lives. Be able to explain the complexity and the edge cases.

1. **Top K Frequent Elements** — return the K most frequent elements in an array.
2. **Group Anagrams** — given a list of strings, group them so anagrams are together.
3. **Longest Substring Without Repeating Characters** — return the length of the longest substring with all distinct chars.
4. **Product of Array Except Self** — return an array where each element is the product of all others, **without division**.
5. **Merge Intervals** — given a list of `[start, end]` intervals, merge all overlapping ones.
6. **Subarray Sum Equals K** — count the number of contiguous subarrays summing to `k`.
7. **Sessionize events** — given a user's event timestamps (sorted), split into sessions where a gap **> 30 min** starts a new session; return the session count.
8. **Kth Largest Element** — return the Kth largest element in an unsorted array.
9. **3Sum** — return all unique triplets in an array that sum to zero.
10. **Flatten arbitrarily nested JSON/list** — flatten a nested dict/list into flat dotted-key rows; handle ragged/missing fields.
11. **Top-N per group** — given a list of `(category, product, revenue)` records, return the top 3 products by revenue **within each category**.
12. **Time-Based Key-Value Store** — design `set(key, value, ts)` and `get(key, ts)` returning the value with the largest timestamp `<= ts`.
13. **Number of Islands** — count connected groups of `1`s in a 2-D grid.
14. **Course Schedule (cycle detect)** — given task dependencies, return whether all tasks can be completed (i.e. the dependency graph is acyclic).
15. **Meeting Rooms II** — given meeting intervals, return the minimum number of rooms needed (max concurrent intervals).
16. **Sort Characters by Frequency** — reorder a string so chars appear in decreasing frequency.

---

## 3. Medium-Hard (~7/10) — The Occasional Stretch

You won't get many of these, and rarely more than one. They're usually a **heap**, a **sliding window**, or a **small design** — not pure algorithm trivia.

1. **Merge K Sorted Lists** — merge `k` sorted lists (or `k` sorted files/streams) into one sorted output.
2. **LRU Cache** — design a cache with `get`/`put` in **O(1)** and a fixed capacity that evicts the least-recently-used key.
3. **Sliding Window Maximum** — given an array and window size `k`, return the max of each window as it slides.
4. **Minimum Window Substring** — return the smallest substring of `s` containing all chars of `t`.
5. **Find Median from a Data Stream** — support adding numbers and querying the running median at any time.
6. **Design a Rate Limiter** — allow at most `N` requests per user per rolling time window; return allow/deny per request.
7. **Course Schedule II** — return a **valid execution order** of tasks given their dependencies (empty if impossible).

---

## 4. Pattern Index

If you're short on time, drilling **one** representative per pattern covers most of the round.

| Pattern | Representative questions |
|---|---|
| Hashmap / frequency | E1, E4, E5, M2, M6 |
| Two-pointer | E7, E10, E11, E14, M9 |
| Sliding window | M3, MH3, MH4, MH6 |
| Intervals / sweep | M5, M15 |
| Heap / top-K | M1, M8, MH1, MH5 |
| Stack | E6 |
| String / parsing | E9, E14, M2, M16 |
| Recursion | M10 |
| BFS/DFS + topological | M13, M14, MH7 |
| Prefix / running aggregate | E8, M4, M6 |
| Design (O(1) / streaming) | M12, MH2, MH5, MH6 |

> **The three already solved in code** live in [doc 04 §7](04_python_for_data_engineers.md): flatten nested JSON (M10), top-K frequent (M1), manual hash-join vs sort-merge (the join behind E7/E12). Start there, then attack the rest cold.
