"""
compare_apis.py — Live side-by-side benchmark of Sequential vs Parallel API
============================================================================
Starts both servers, fires identical payloads at each endpoint,
and prints a detailed comparison table with real HTTP round-trip times,
server-reported compute times, throughput, and memory deltas.

Usage:
    # Both servers must be running first:
    uvicorn blackrock_sequential:app --port 8001 &
    uvicorn blackrock_parallel:app   --port 8002 &

    python compare_apis.py                    # 10_000 transactions (quick)
    python compare_apis.py --count 100000     # 100K
    python compare_apis.py --count 1000000    # 1M (takes a few minutes)
    python compare_apis.py --count 50000 --rounds 5   # 5 warm runs, averaged

    # Or let this script manage the servers automatically:
    python compare_apis.py --autostart
"""

import argparse
import json
import math
import os
import random
import signal
import subprocess
import sys
import time
import tracemalloc
from datetime import datetime, timedelta
from typing import Optional
try:
    import urllib.request
    import urllib.error
except ImportError:
    pass

# ─────────────────────────────────────────────────────────────────────────────
#  Config
# ─────────────────────────────────────────────────────────────────────────────
SEQ_BASE = "http://127.0.0.1:8001"
PAR_BASE = "http://127.0.0.1:8002"
DATE_FMT = "%Y-%m-%d %H:%M:%S"
BASE_DATE = datetime(2023, 1, 1)

ENDPOINTS = [
    # (label, seq_path, par_path, payload_factory)
    ("PARSE",     "/blackrock/sequential/transactions:parse",
                  "/blackrock/parallel/transactions:parse",     "parse"),
    ("VALIDATE",  "/blackrock/sequential/transactions:validator",
                  "/blackrock/parallel/transactions:validator", "validate"),
    ("FILTER",    "/blackrock/sequential/transactions:filter",
                  "/blackrock/parallel/transactions:filter",    "filter"),
]

# ─────────────────────────────────────────────────────────────────────────────
#  Data generators
# ─────────────────────────────────────────────────────────────────────────────

def gen_txns(n: int) -> list:
    rng = random.Random(42)
    return [
        {
            "date":   (BASE_DATE + timedelta(seconds=rng.randint(0, 31_536_000))).strftime(DATE_FMT),
            "amount": round(rng.uniform(1.0, 9_999.99), 2),
        }
        for _ in range(n)
    ]

def enrich(t: dict) -> dict:
    c = math.ceil(t["amount"] / 100) * 100
    return {**t, "ceiling": float(c), "remanent": round(c - t["amount"], 10)}

def build_payload(kind: str, n: int) -> dict:
    txns = gen_txns(n)
    if kind == "parse":
        return {"transactions": txns}
    if kind == "validate":
        return {"wage": 50000, "transactions": [enrich(t) for t in txns]}
    if kind == "filter":
        return {
            "q": [{"fixed": 0,  "start": "2023-07-01 00:00:00", "end": "2023-07-31 23:59:59"}],
            "p": [{"extra": 30, "start": "2023-10-01 00:00:00", "end": "2023-12-31 23:59:59"}],
            "k": [{"start":     "2023-01-01 00:00:00",          "end": "2023-12-31 23:59:59"}],
            "wage": 50000,
            "transactions": txns,
        }
    raise ValueError(f"Unknown payload kind: {kind}")

# ─────────────────────────────────────────────────────────────────────────────
#  HTTP helper — pure stdlib, no httpx/requests needed
# ─────────────────────────────────────────────────────────────────────────────

class HttpResult:
    def __init__(self, status: int, body: dict, wall_ms: float,
                 server_compute_ms: Optional[float] = None,
                 server_tps: Optional[float] = None,
                 server_strategy: Optional[str] = None,
                 response_size_kb: float = 0.0):
        self.status             = status
        self.body               = body
        self.wall_ms            = wall_ms
        self.server_compute_ms  = server_compute_ms
        self.server_tps         = server_tps
        self.server_strategy    = server_strategy
        self.response_size_kb   = response_size_kb

    @property
    def ok(self): return self.status == 200

    @property
    def network_overhead_ms(self):
        if self.server_compute_ms:
            return self.wall_ms - self.server_compute_ms
        return None


def http_post(url: str, payload: dict) -> HttpResult:
    body_bytes = json.dumps(payload).encode()
    req = urllib.request.Request(
        url, data=body_bytes,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=300) as resp:
            raw = resp.read()
            wall_ms = (time.perf_counter() - t0) * 1000
            data    = json.loads(raw)
            meta    = data.get("meta", {})
            return HttpResult(
                status             = resp.status,
                body               = data,
                wall_ms            = wall_ms,
                server_compute_ms  = meta.get("compute_ms") or meta.get("total_ms"),
                server_tps         = meta.get("throughput_tps"),
                server_strategy    = meta.get("strategy"),
                response_size_kb   = len(raw) / 1024,
            )
    except urllib.error.HTTPError as e:
        wall_ms = (time.perf_counter() - t0) * 1000
        return HttpResult(status=e.code, body={}, wall_ms=wall_ms)
    except Exception as e:
        wall_ms = (time.perf_counter() - t0) * 1000
        print(f"  ✗ Request failed: {e}", file=sys.stderr)
        return HttpResult(status=0, body={}, wall_ms=wall_ms)

# ─────────────────────────────────────────────────────────────────────────────
#  Server health check + optional autostart
# ─────────────────────────────────────────────────────────────────────────────

def is_server_up(base_url: str) -> bool:
    try:
        urllib.request.urlopen(f"{base_url}/docs", timeout=2)
        return True
    except:
        return False

def wait_for_server(base_url: str, label: str, timeout: int = 15):
    print(f"  Waiting for {label} ({base_url}) ...", end="", flush=True)
    deadline = time.time() + timeout
    while time.time() < deadline:
        if is_server_up(base_url):
            print(" ✓")
            return True
        time.sleep(0.5)
        print(".", end="", flush=True)
    print(" ✗ TIMEOUT")
    return False

_procs = []

def start_servers():
    """Start both API servers as subprocesses."""
    global _procs
    print("\nStarting servers...")
    seq = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "blackrock_sequential:app",
         "--port", "8001", "--log-level", "warning"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    par = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "blackrock_parallel:app",
         "--port", "8002", "--log-level", "warning"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    _procs = [seq, par]

    ok_seq = wait_for_server(SEQ_BASE, "Sequential :8001")
    ok_par = wait_for_server(PAR_BASE, "Parallel   :8002")
    if not (ok_seq and ok_par):
        stop_servers()
        sys.exit(1)

def stop_servers():
    for p in _procs:
        try:
            p.send_signal(signal.SIGTERM)
            p.wait(timeout=5)
        except:
            p.kill()

# ─────────────────────────────────────────────────────────────────────────────
#  Multi-round runner + averager
# ─────────────────────────────────────────────────────────────────────────────

class RoundResult:
    def __init__(self, label: str, n: int, rounds: int,
                 seq_wall_avg: float, par_wall_avg: float,
                 seq_compute_avg: float, par_compute_avg: float,
                 seq_tps_avg: float, par_tps_avg: float,
                 seq_resp_kb: float, par_resp_kb: float):
        self.label           = label
        self.n               = n
        self.rounds          = rounds
        self.seq_wall_avg    = seq_wall_avg
        self.par_wall_avg    = par_wall_avg
        self.seq_compute_avg = seq_compute_avg
        self.par_compute_avg = par_compute_avg
        self.seq_tps_avg     = seq_tps_avg
        self.par_tps_avg     = par_tps_avg
        self.seq_resp_kb     = seq_resp_kb
        self.par_resp_kb     = par_resp_kb

    @property
    def wall_winner(self):
        return "SEQ" if self.seq_wall_avg < self.par_wall_avg else "PAR"

    @property
    def wall_speedup(self):
        if self.wall_winner == "SEQ":
            return self.par_wall_avg / self.seq_wall_avg
        return self.seq_wall_avg / self.par_wall_avg

    @property
    def ipc_overhead_ms(self):
        """Estimated IPC overhead = parallel wall - parallel compute."""
        if self.par_compute_avg:
            return max(0, self.par_wall_avg - self.par_compute_avg)
        return None


def run_endpoint(label: str, seq_path: str, par_path: str,
                 payload_kind: str, n: int, rounds: int) -> RoundResult:
    seq_walls, par_walls = [], []
    seq_computes, par_computes = [], []
    seq_tps_list, par_tps_list = [], []
    seq_kb_list, par_kb_list = [], []

    for r in range(rounds):
        payload = build_payload(payload_kind, n)   # fresh data each round

        print(f"    Round {r+1}/{rounds} — SEQ ...", end="", flush=True)
        s = http_post(f"{SEQ_BASE}{seq_path}", payload)
        print(f" {s.wall_ms:.0f}ms  |  PAR ...", end="", flush=True)
        p = http_post(f"{PAR_BASE}{par_path}", payload)
        print(f" {p.wall_ms:.0f}ms")

        if not s.ok or not p.ok:
            print(f"    ✗ Bad response SEQ={s.status} PAR={p.status}", file=sys.stderr)
            continue

        seq_walls.append(s.wall_ms)
        par_walls.append(p.wall_ms)
        if s.server_compute_ms: seq_computes.append(s.server_compute_ms)
        if p.server_compute_ms: par_computes.append(p.server_compute_ms)
        if s.server_tps:        seq_tps_list.append(s.server_tps)
        if p.server_tps:        par_tps_list.append(p.server_tps)
        seq_kb_list.append(s.response_size_kb)
        par_kb_list.append(p.response_size_kb)

    avg = lambda lst: sum(lst) / len(lst) if lst else 0.0

    return RoundResult(
        label=label, n=n, rounds=rounds,
        seq_wall_avg    = avg(seq_walls),
        par_wall_avg    = avg(par_walls),
        seq_compute_avg = avg(seq_computes),
        par_compute_avg = avg(par_computes),
        seq_tps_avg     = avg(seq_tps_list),
        par_tps_avg     = avg(par_tps_list),
        seq_resp_kb     = avg(seq_kb_list),
        par_resp_kb     = avg(par_kb_list),
    )

# ─────────────────────────────────────────────────────────────────────────────
#  Report printer
# ─────────────────────────────────────────────────────────────────────────────

W = 72

def _bar(val: float, max_val: float, width: int = 20) -> str:
    filled = int((val / max_val) * width) if max_val else 0
    return "█" * filled + "░" * (width - filled)

def print_report(results: list, n: int, rounds: int, cpu_count: int):
    print("\n" + "═" * W)
    print(f"{'SEQUENTIAL  vs  PARALLEL  —  LIVE API COMPARISON':^{W}}")
    print(f"{'Transactions: ' + f'{n:,}' + '  |  Rounds (averaged): ' + str(rounds) + '  |  CPUs: ' + str(cpu_count):^{W}}")
    print("═" * W)

    for r in results:
        winner_tag  = f"◄ {r.wall_winner} wins {r.wall_speedup:.2f}x"
        max_wall    = max(r.seq_wall_avg, r.par_wall_avg)

        print(f"\n  ┌── {r.label} endpoint {'─' * (W - len(r.label) - 7)}┐")

        # Wall time rows with ASCII bar chart
        print(f"  │  {'Metric':<26} {'Sequential':>12}   {'Parallel':>12}   {'Winner'}")
        print(f"  │  {'─'*26} {'─'*12}   {'─'*12}   {'─'*12}")

        def row(metric, sv, pv, unit="ms", lower_better=True):
            best = min(sv, pv) if lower_better else max(sv, pv)
            s_mark = " ◄" if sv == best else "  "
            p_mark = " ◄" if pv == best else "  "
            print(f"  │  {metric:<26} {sv:>11.1f}{unit}{s_mark}   {pv:>11.1f}{unit}{p_mark}")

        row("Wall time (avg)",     r.seq_wall_avg,    r.par_wall_avg)
        row("Server compute (avg)",r.seq_compute_avg, r.par_compute_avg)
        if r.ipc_overhead_ms is not None:
            print(f"  │  {'IPC overhead (parallel)':<26} {'n/a':>12}   {r.ipc_overhead_ms:>11.1f}ms")
        row("Throughput",          r.seq_tps_avg,     r.par_tps_avg, unit=" tps", lower_better=False)
        row("Response size",       r.seq_resp_kb,     r.par_resp_kb, unit=" KB")

        # Mini ASCII bar chart
        print(f"  │")
        print(f"  │  Wall time bars (avg, ms):")
        print(f"  │  SEQ  {_bar(r.seq_wall_avg, max_wall)}  {r.seq_wall_avg:.0f}ms")
        print(f"  │  PAR  {_bar(r.par_wall_avg, max_wall)}  {r.par_wall_avg:.0f}ms")
        print(f"  │")
        print(f"  │  → {winner_tag}")
        print(f"  └{'─' * (W - 2)}┘")

    # ── Grand summary table ───────────────────────────────────────────────────
    print(f"\n{'═' * W}")
    print(f"  {'GRAND SUMMARY':^{W-4}}")
    print(f"  {'Endpoint':<12} {'SEQ wall':>10} {'PAR wall':>10} {'Winner':>10} {'Speedup':>9} {'IPC overhead':>14}")
    print(f"  {'─'*12} {'─'*10} {'─'*10} {'─'*10} {'─'*9} {'─'*14}")
    for r in results:
        ipc_str = f"{r.ipc_overhead_ms:.0f}ms" if r.ipc_overhead_ms is not None else "n/a"
        print(
            f"  {r.label:<12} {r.seq_wall_avg:>9.0f}ms {r.par_wall_avg:>9.0f}ms "
            f"{r.wall_winner:>10}  {r.wall_speedup:>7.2f}x  {ipc_str:>14}"
        )

    print(f"\n{'─' * W}")
    print("  KEY TAKEAWAYS")
    print(f"{'─' * W}")
    seq_wins = sum(1 for r in results if r.wall_winner == "SEQ")
    par_wins = len(results) - seq_wins
    print(f"  ① Sequential wins {seq_wins}/{len(results)} endpoints, Parallel wins {par_wins}/{len(results)}")

    all_ipc = [r.ipc_overhead_ms for r in results if r.ipc_overhead_ms is not None]
    if all_ipc:
        avg_ipc = sum(all_ipc) / len(all_ipc)
        print(f"  ② Average IPC overhead (pickle + pipe)   : {avg_ipc:.0f}ms per request")

    best_par = min(results, key=lambda r: r.par_wall_avg)
    best_seq = min(results, key=lambda r: r.seq_wall_avg)
    print(f"  ③ Fastest sequential endpoint             : {best_seq.label} ({best_seq.seq_wall_avg:.0f}ms)")
    print(f"  ④ Fastest parallel endpoint               : {best_par.label} ({best_par.par_wall_avg:.0f}ms)")
    print(f"  ⑤ CPU cores used by parallel workers      : {cpu_count}")
    print(f"  ⑥ Transactions per request                : {n:,}")
    print(f"\n  WHEN PARALLEL WOULD WIN:")
    print(f"    • Per-transaction work > ~1ms (DB lookup, ML inference, heavy regex)")
    print(f"    • Shared pool (keep ProcessPoolExecutor alive across requests)")
    print(f"    • numpy/pandas batch ops that release the GIL without pickling")
    print("═" * W + "\n")

# ─────────────────────────────────────────────────────────────────────────────
#  Entry point
# ─────────────────────────────────────────────────────────────────────────────

def main():
    global SEQ_BASE, PAR_BASE
    parser = argparse.ArgumentParser(description="Live Sequential vs Parallel API comparison")
    parser.add_argument("--count",     type=int, default=10_000,
                        help="Transactions per request (default: 10_000)")
    parser.add_argument("--rounds",    type=int, default=3,
                        help="Rounds to average per endpoint (default: 3)")
    parser.add_argument("--autostart", action="store_true",
                        help="Auto-start both API servers (requires uvicorn installed)")
    parser.add_argument("--seq-url",   default=SEQ_BASE,
                        help=f"Sequential API base URL (default: {SEQ_BASE})")
    parser.add_argument("--par-url",   default=PAR_BASE,
                        help=f"Parallel API base URL (default: {PAR_BASE})")
    args = parser.parse_args()

    SEQ_BASE = args.seq_url
    PAR_BASE = args.par_url

    if args.autostart:
        start_servers()
        import atexit
        atexit.register(stop_servers)
    else:
        # Check both servers are reachable
        print("\nChecking servers...")
        if not is_server_up(SEQ_BASE):
            print(f"  ✗ Sequential server not reachable at {SEQ_BASE}")
            print(f"    Start it with:  uvicorn blackrock_sequential:app --port 8001")
            sys.exit(1)
        if not is_server_up(PAR_BASE):
            print(f"  ✗ Parallel server not reachable at {PAR_BASE}")
            print(f"    Start it with:  uvicorn blackrock_parallel:app --port 8002")
            sys.exit(1)
        print("  ✓ Sequential server up")
        print("  ✓ Parallel server up")

    N      = args.count
    ROUNDS = args.rounds
    CPUS   = os.cpu_count()

    print(f"\n{'─'*W}")
    print(f"  Running {len(ENDPOINTS)} endpoints × {ROUNDS} rounds × {N:,} transactions")
    print(f"  Sequential → {SEQ_BASE}")
    print(f"  Parallel   → {PAR_BASE}  (workers={CPUS})")
    print(f"{'─'*W}\n")

    results = []
    for label, seq_path, par_path, kind in ENDPOINTS:
        print(f"  [{label}]")
        r = run_endpoint(label, seq_path, par_path, kind, N, ROUNDS)
        results.append(r)
        print()

    print_report(results, N, ROUNDS, CPUS)


if __name__ == "__main__":
    main()