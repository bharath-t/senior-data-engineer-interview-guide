# Concurrency, the GIL, Threads vs Processes — training notes

Built as a teaching session (2026-06-23). Every claim below was proven with a live
demo; the runnable scripts are in `gil_demos/` next to this file.

---

## 1. Core mental model

**Process** = independent program with its **own memory space**. Isolated. Expensive to start.
**Thread** = unit of execution *inside* a process. Threads **share memory** (same variables/objects).
Cheap to start, but shared memory => race conditions if you mutate shared state.

**GIL (Global Interpreter Lock)** = CPython has ONE lock protecting the interpreter.
**Only one thread executes Python bytecode at a time, per process.** A thread must hold the
GIL to run Python code. So N threads in one process run Python on effectively one core at a time.

## 2. The decision that drives everything: CPU-bound vs I/O-bound

| Work type | What it's doing             | GIL during work | Threads help? | Use |
|-----------|-----------------------------|-----------------|---------------|-----|
| CPU-bound | running bytecode (compute)  | held            | ❌ no          | **Processes** |
| I/O-bound | waiting (net/disk/DB)       | **released**    | ✅ yes         | **Threads / asyncio** |

- CPU-bound: thread needs the GIL the whole time → threads serialize → no speedup. Use **processes** (each has its own GIL on its own core).
- I/O-bound: while waiting, Python releases the GIL → other threads run → waits overlap. Use **threads** (or asyncio for thousands of waits).

## 3. Measured results (this machine: 8 cores, Python 3.x)

CPU-bound (summing a big range — pure bytecode):
```
serial    : 1.80 s
threads   : 1.75 s   (1.0x)   <- GIL: no speedup
processes : 1.04 s   (1.7x)   <- own GIL each, real parallelism
```
Bigger tasks (overhead amortizes):
```
serial    : 7.17 s
processes : 1.98 s   (3.6x)   <- approaches the 4-worker ideal
```
I/O-bound (time.sleep, which releases the GIL — stands in for a network call):
```
serial    : 4.02 s
threads   : 1.01 s   (4.0x)   <- same threads that were useless above
```

## 4. Why processes weren't a full 4x

Processes aren't free:
1. **Startup cost** — spinning up OS processes takes real time.
2. **Pickling** — args + return values are serialized across the process boundary (no shared
   memory). Cheap for an int; expensive for a big DataFrame.
Small tasks fanned out to processes can be **slower** than serial. Make tasks chunky enough
that compute >> overhead.

## 5. Decision rule (lead with this in interviews)

```
CPU-bound (numbers, parsing, compression) ───► ProcessPoolExecutor
I/O-bound (HTTP, DB, S3, disk) ─────────────► ThreadPoolExecutor  (simple)
                                          └──► asyncio            (thousands of waits, 1 thread)
```
DE framing: 100 API calls / S3 reads → threads or asyncio. Heavy pure-Python parsing /
pandas transforms → processes. Nuance: Spark/numpy/pandas C-internals often release the GIL
themselves, so "threads never help CPU work" isn't absolute — but the table above is the default.

## 6. Two gotchas (both visible in the demo code)

- **`if __name__ == "__main__":` guard** is REQUIRED for ProcessPool. Child processes re-import
  the script to find the function defs; without the guard they'd re-run the pool code and
  recursively spawn processes. Threads don't need it (same process, no re-import).
- **Picklability**: anything crossing the process boundary must be picklable. Lambdas, local/
  nested functions, open file handles, live DB connections → NOT picklable → ProcessPool fails.

## 7. Glossary of the APIs used
- `concurrent.futures.ThreadPoolExecutor(max_workers=N)` — pool of N threads.
- `concurrent.futures.ProcessPoolExecutor(max_workers=N)` — pool of N processes.
- `executor.map(fn, iterable)` — like `map`, runs fn over items across the pool, returns
  results in input order. Use `as_completed(futures)` if you want them as they finish.
- `time.perf_counter()` — high-resolution wall-clock timer for benchmarking.
- `time.sleep(s)` — releases the GIL while sleeping (so it models I/O, not CPU work).
