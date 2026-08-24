"""
Worker functions for 02_threadpool_vs_processpool.ipynb.

Kept in a real module (not a notebook cell) so that ProcessPoolExecutor's
spawned workers can import + unpickle them. A function defined in a Jupyter
cell lives in __main__ and can't be found by spawned workers (macOS/Windows),
which is exactly why these live here.
"""
import time
import math


def io_bound_task(endpoint_id: int) -> str:
    """Simulates fetching from a REST endpoint (network latency = sleep)."""
    time.sleep(0.3)   # 300 ms network round-trip
    return f"endpoint_{endpoint_id}: 200 OK"


def cpu_bound_task(n: int) -> int:
    """Pure CPU work: count primes below n. Holds the GIL the whole time."""
    def is_prime(x):
        if x < 2:
            return False
        for i in range(2, int(math.sqrt(x)) + 1):
            if x % i == 0:
                return False
        return True
    return sum(1 for i in range(2, n) if is_prime(i))
