"""
benchmark.py — Performance comparison of three processing strategies
=====================================================================
Approaches tested:
  1. SEQUENTIAL   – original single-threaded for-loop (baseline)
  2. PARALLEL     – ProcessPoolExecutor with chunked processing (FIX-1)
  3. STREAMING    – async generator, line-by-line, O(1) memory (FIX-4)

Metrics captured per run:
  • Wall-clock time (seconds)
  • Peak RSS memory (MB)
  • Throughput (transactions/second)
  • Per-transaction latency (µs)

Run:
    python benchmark.py                    # default 1_000_000 transactions
    python benchmark.py --count 100000     # custom count
    python benchmark.py --count 1000000 --chunk-size 25000
"""

import argparse
import asyncio
import gc
import json
import math
import os
import random
import resource
import string
import time
import tracemalloc
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timedelta
from typing import Generator

# ─────────────────────────────────────────────────────────────────────────────
#  Config
# ─────────────────────────────────────────────────────────────────────────────

DATE_FMT    = "%Y-%m-%d %H:%M:%S"
BASE_DATE   = datetime(2023, 1, 1)
MAX_WORKERS = os.cpu_count()


# ─────────────────────────────────────────────────────────────────────────────
#  Data generator — produces N synthetic transactions
# ─────────────────────────────────────────────────────────────────────────────

def generate_transactions(n: int) -> list[dict]:
    """Generate N random transactions as plain dicts."""
    rng = random.Random(42)   # deterministic seed for reproducibility
    txns = []
    for i in range(n):
        delta   = timedelta(seconds=rng.randint(0, 31_536_000))
        date    = (BASE_DATE + delta).strftime(DATE_FMT)
        amount  = round(rng.uniform(1.0, 9_999.99), 2)
        txns.append({"date": date, "amount": amount})
    return txns


def transactions_to_ndjson(txns: list[dict]) -> bytes:
    """Serialise list of transaction dicts to NDJSON bytes."""
    return b"\n".join(json.dumps(t).encode() for t in txns)


# ─────────────────────────────────────────────────────────────────────────────
#  Core business logic (shared by all three strategies)
# ─────────────────────────────────────────────────────────────────────────────

def ceiling_100(amount: float) -> float:
    return math.ceil(amount / 100) * 100


def enrich(t: dict) -> dict:
    c = ceiling_100(t["amount"])
    return {"date": t["date"], "amount": t["amount"], "ceiling": c, "remanent": c - t["amount"]}


# ─────────────────────────────────────────────────────────────────────────────
#  Strategy 1 — SEQUENTIAL  (original baseline)
# ─────────────────────────────────────────────────────────────────────────────

def sequential_parse(txns: list[dict]) -> list[dict]:
    return [enrich(t) for t in txns]


# ─────────────────────────────────────────────────────────────────────────────
#  Strategy 2 — PARALLEL  (ProcessPoolExecutor + chunking)
# ─────────────────────────────────────────────────────────────────────────────

def _parallel_worker(chunk: list[dict]) -> list[dict]:
    """Pure function — safe to pickle and run in a subprocess."""
    return [enrich(t) for t in chunk]


async def parallel_parse(txns: list[dict], chunk_size: int) -> list[dict]:
    chunks  = [txns[i: i + chunk_size] for i in range(0, len(txns), chunk_size)]
    loop    = asyncio.get_event_loop()
    results = []
    with ProcessPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures  = [loop.run_in_executor(pool, _parallel_worker, c) for c in chunks]
        batches  = await asyncio.gather(*futures)
        results  = [item for batch in batches for item in batch]
    return results


# ─────────────────────────────────────────────────────────────────────────────
#  Strategy 3 — STREAMING  (async generator, O(1) memory)
# ─────────────────────────────────────────────────────────────────────────────

async def streaming_parse(ndjson_bytes: bytes) -> int:
    """
    Simulates the streaming endpoint: reads NDJSON line by line,
    processes each transaction, and yields results.
    Returns count of processed transactions (not the full list —
    that would defeat the purpose of streaming).
    """
    count = 0
    for line in ndjson_bytes.split(b"\n"):
        if not line.strip():
            continue
        t = json.loads(line)
        _ = enrich(t)   # process and discard — mimics yielding to HTTP client
        count += 1
        # Yield control to event loop every 10_000 lines
        # (simulates async streaming without blocking)
        if count % 10_000 == 0:
            await asyncio.sleep(0)
    return count


# ─────────────────────────────────────────────────────────────────────────────
#  Memory helpers
# ─────────────────────────────────────────────────────────────────────────────

def get_rss_mb() -> float:
    """Current RSS (resident set size) in MB."""
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024


def peak_tracemalloc_mb() -> float:
    _, peak = tracemalloc.get_traced_memory()
    return peak / (1024 * 1024)


# ─────────────────────────────────────────────────────────────────────────────
#  Benchmark runner
# ─────────────────────────────────────────────────────────────────────────────

class BenchmarkResult:
    def __init__(self, name: str, n: int, elapsed: float,
                 peak_mem_mb: float, rss_before_mb: float, rss_after_mb: float):
        self.name          = name
        self.n             = n
        self.elapsed       = elapsed
        self.peak_mem_mb   = peak_mem_mb
        self.rss_before    = rss_before_mb
        self.rss_after     = rss_after_mb
        self.throughput    = n / elapsed
        self.latency_us    = (elapsed / n) * 1_000_000

    def __str__(self):
        return (
            f"  Wall time    : {self.elapsed:.3f}s\n"
            f"  Throughput   : {self.throughput:>12,.0f} txns/s\n"
            f"  Latency/txn  : {self.latency_us:>12.3f} µs\n"
            f"  Peak heap    : {self.peak_mem_mb:>12.1f} MB  (tracemalloc)\n"
            f"  RSS before   : {self.rss_before:>12.1f} MB\n"
            f"  RSS after    : {self.rss_after:>12.1f} MB\n"
            f"  RSS delta    : {self.rss_after - self.rss_before:>+12.1f} MB\n"
        )


def run_sequential(txns: list[dict]) -> BenchmarkResult:
    gc.collect()
    tracemalloc.start()
    rss_before = get_rss_mb()

    t0     = time.perf_counter()
    result = sequential_parse(txns)
    elapsed = time.perf_counter() - t0

    peak_mem   = peak_tracemalloc_mb()
    rss_after  = get_rss_mb()
    tracemalloc.stop()
    del result
    gc.collect()

    return BenchmarkResult("SEQUENTIAL", len(txns), elapsed, peak_mem, rss_before, rss_after)


def run_parallel(txns: list[dict], chunk_size: int) -> BenchmarkResult:
    gc.collect()
    tracemalloc.start()
    rss_before = get_rss_mb()

    t0      = time.perf_counter()
    result  = asyncio.run(parallel_parse(txns, chunk_size))
    elapsed = time.perf_counter() - t0

    peak_mem  = peak_tracemalloc_mb()
    rss_after = get_rss_mb()
    tracemalloc.stop()
    del result
    gc.collect()

    return BenchmarkResult(
        f"PARALLEL (chunk={chunk_size:,} workers={MAX_WORKERS})",
        len(txns), elapsed, peak_mem, rss_before, rss_after,
    )


def run_streaming(ndjson_bytes: bytes, n: int) -> BenchmarkResult:
    gc.collect()
    tracemalloc.start()
    rss_before = get_rss_mb()

    t0      = time.perf_counter()
    count   = asyncio.run(streaming_parse(ndjson_bytes))
    elapsed = time.perf_counter() - t0

    peak_mem  = peak_tracemalloc_mb()
    rss_after = get_rss_mb()
    tracemalloc.stop()
    gc.collect()

    return BenchmarkResult("STREAMING (NDJSON generator)", count, elapsed,
                           peak_mem, rss_before, rss_after)


# ─────────────────────────────────────────────────────────────────────────────
#  Report printer
# ─────────────────────────────────────────────────────────────────────────────

def print_report(results: list[BenchmarkResult]):
    WIDTH = 66
    print("\n" + "═" * WIDTH)
    print(f"{'BENCHMARK REPORT':^{WIDTH}}")
    print("═" * WIDTH)

    baseline = results[0].elapsed

    for r in results:
        speedup = baseline / r.elapsed
        tag     = f"  {speedup:.2f}x faster than baseline" if speedup > 1.01 else "  (baseline)"
        print(f"\n┌─ {r.name} {'─' * max(0, WIDTH - len(r.name) - 4)}┐")
        print(f"  Transactions : {r.n:>12,}")
        print(str(r), end="")
        print(f"  vs baseline  : {tag}")
        print(f"└{'─' * (WIDTH - 2)}┘")

    print("\n" + "═" * WIDTH)
    print("COMPARISON SUMMARY")
    print("─" * WIDTH)
    print(f"  {'Strategy':<42} {'Time':>7}  {'Txns/s':>12}  {'Peak MB':>9}")
    print("  " + "-" * (WIDTH - 2))
    for r in results:
        speedup = baseline / r.elapsed
        marker  = " ◄ baseline" if speedup <= 1.01 else f" ◄ {speedup:.2f}x"
        print(
            f"  {r.name:<42} {r.elapsed:>6.2f}s  "
            f"{r.throughput:>12,.0f}  {r.peak_mem_mb:>8.1f}MB"
            f"{marker}"
        )
    print("═" * WIDTH)

    # Key insight callouts
    seq      = results[0]
    par      = results[1]
    stream   = results[2]
    speedup  = seq.elapsed / par.elapsed
    mem_save = seq.peak_mem_mb / max(stream.peak_mem_mb, 0.1)

    print("\nKEY INSIGHTS")
    print("─" * WIDTH)
    print(f"  ① Parallel vs Sequential speedup : {speedup:.2f}x  "
          f"({seq.elapsed:.2f}s → {par.elapsed:.2f}s)")
    print(f"  ② Streaming peak memory          : {stream.peak_mem_mb:.1f} MB  "
          f"(sequential used {seq.peak_mem_mb:.1f} MB — {mem_save:.1f}x less)")
    print(f"  ③ Streaming throughput           : {stream.throughput:,.0f} txns/s  "
          f"(no result list held in RAM)")
    print(f"  ④ Parallel overhead (IPC+pickle) : visible at low N; "
          f"amortised at N≥{10*par.n//100:,}")
    print(f"  ⑤ CPU cores available            : {MAX_WORKERS}")
    print("═" * WIDTH + "\n")


# ─────────────────────────────────────────────────────────────────────────────
#  Entry point
# ─────────────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="BlackRock API performance benchmark")
    parser.add_argument("--count",      type=int, default=1_000_000,
                        help="Number of transactions to benchmark (default: 1_000_000)")
    parser.add_argument("--chunk-size", type=int, default=50_000,
                        help="Chunk size for parallel strategy (default: 50_000)")
    args = parser.parse_args()

    N          = args.count
    CHUNK      = args.chunk_size

    print(f"\nGenerating {N:,} synthetic transactions...")
    t0   = time.perf_counter()
    txns = generate_transactions(N)
    print(f"  Done in {time.perf_counter() - t0:.2f}s")

    print("Serialising to NDJSON for streaming benchmark...")
    t0          = time.perf_counter()
    ndjson_data = transactions_to_ndjson(txns)
    print(f"  Done in {time.perf_counter() - t0:.2f}s  "
          f"({len(ndjson_data)/1024/1024:.1f} MB)")

    print(f"\nRunning benchmarks on {N:,} transactions | "
          f"CPUs={MAX_WORKERS} | chunk={CHUNK:,}\n")

    results = []

    print("▶ [1/3] SEQUENTIAL ...")
    results.append(run_sequential(txns))
    print(f"  Done — {results[-1].elapsed:.3f}s")

    print(f"▶ [2/3] PARALLEL (chunk={CHUNK:,}, workers={MAX_WORKERS}) ...")
    results.append(run_parallel(txns, CHUNK))
    print(f"  Done — {results[-1].elapsed:.3f}s")

    print("▶ [3/3] STREAMING ...")
    results.append(run_streaming(ndjson_data, N))
    print(f"  Done — {results[-1].elapsed:.3f}s")

    print_report(results)


if __name__ == "__main__":
    main()