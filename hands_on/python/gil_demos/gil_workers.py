"""
Picklable worker functions for the gil_demos notebooks.

Defined in a module (not a notebook cell) so ProcessPoolExecutor's spawned
workers can import them. Functions used only by threads/asyncio would work
inline too, but keeping them all here keeps the notebooks clean.
"""
import time


def cpu_sum(n):                       # demo 01: pure CPU loop
    total = 0
    for i in range(n):
        total += i
    return total


def io_sleep(seconds):                # demo 02: I/O stand-in (releases the GIL)
    time.sleep(seconds)
    return seconds


def do_work(task_id, duration=1.0):   # demo 03: I/O-bound task
    time.sleep(duration)
    return f"Task {task_id} completed"


def do_cpu_work(task_id):             # demo 03: CPU-bound task
    result = 0
    for i in range(10_000_000):
        result += i * i
    return f"Task {task_id} computed {result}"


def process_file(file_id):            # demo 04: CPU-intense per-file work
    total = 0
    for i in range(5_000_000):
        total += i * i
    return file_id, total
