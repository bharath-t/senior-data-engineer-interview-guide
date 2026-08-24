# Python for Data Engineers — Hands-On Lab

Runnable companion to [docs/04_python_for_data_engineers.md](../../docs/04_python_for_data_engineers.md). Covers API calls (requests/retries/pagination/async) and the GIL / concurrency model (threads vs processes vs asyncio).

## Setup

```bash
pip install requests httpx nest_asyncio
```

- `requests` — API-calls notebook (live calls fall back gracefully offline).
- `httpx` — optional async HTTP (the asyncio notebook skips its httpx section if missing).
- `nest_asyncio` — lets `asyncio.run()` work **inside Jupyter** (the async notebooks call `nest_asyncio.apply()` in their first cell).

Open the notebooks in Jupyter Lab or VS Code and run top to bottom.

---

## Notebooks

### Top level

| Notebook | Teaches |
|---|---|
| `01_api_calls_retries.ipynb` | `requests` session with retry + exponential backoff, params/headers/timeout, bearer auth, POST JSON, offset & cursor pagination, streaming, token-bucket rate limit |
| `02_threadpool_vs_processpool.ipynb` | The GIL in action: I/O-bound → threads win; CPU-bound → threads lose, **processes win** (timed) |
| `03_asyncio_fanout.ipynb` | `asyncio.gather` fan-out, `Semaphore`-bounded concurrency, `return_exceptions`, optional real `httpx` calls |

### `gil_demos/` — concurrency model, one idea per notebook

| Notebook | Teaches |
|---|---|
| `01_cpu_serial_threads_processes.ipynb` | CPU-bound: serial vs threads (no speedup — GIL) vs processes (scales with cores) |
| `02_io_threads_win.ipynb` | I/O-bound: threads overlap waits, beat serial |
| `03_four_approaches_side_by_side.ipynb` | Serial / threading / multiprocessing / asyncio on the same workload |
| `04_cores_50_files.ipynb` | CPU work over 50 "files": process speedup vs pool size; threads stay flat |
| `05_asyncio_event_loop.ipynb` | How the event loop interleaves awaits |
| `06_asyncio_blocking_trap.ipynb` | A blocking call inside `async` destroys concurrency (the classic trap) |
| `07_asyncio_semaphore_bounded.ipynb` | Bounding concurrency with a `Semaphore` |

### `api_drills/` — practice

| Notebook | Teaches |
|---|---|
| `pa1_pagination.ipynb` | Pagination drill (imports `fake_api.py`) |
| `pa4_async_fanout.ipynb` | Async fan-out drill |

---

## Why some `.py` files remain (and the lesson in them)

These stay as plain modules **on purpose** — they're imported, not run:

| File | Role |
|---|---|
| `concurrency_workers.py` | CPU/IO worker functions for `02_*` |
| `gil_demos/gil_workers.py` | Worker functions for the `gil_demos/01–04` notebooks |
| `api_drills/fake_api.py` | Shared fake-API helper for the drills |

**The reason is itself an interview point:** `ProcessPoolExecutor` spawns worker processes that **re-import the module** to find the target function. A function defined in a Jupyter cell lives in `__main__`, which spawned workers can't import (macOS/Windows use *spawn*), so it can't be pickled to them → the demo would fail. Putting the workers in a real module makes them importable, so `ProcessPoolExecutor` works inside the notebook. (Thread/asyncio workers don't have this constraint — they share the interpreter — but keeping all workers in one module keeps the notebooks clean.)

---

## Notes & practice (markdown)

| File | What it is |
|---|---|
| `concurrency_gil_training.md` | Narrative walk-through of the GIL / threads / processes / asyncio model |
| `practice_questions.md` / `practice_solutions.md` | Concurrency practice set + answers |
| `api_drills/solutions.md` | Worked solutions for the API drills |
