import asyncio
import math
import os
import sys
import time
import uuid
from concurrent.futures import ProcessPoolExecutor
from contextlib import asynccontextmanager
from datetime import datetime
from typing import List, Optional

from fastapi import FastAPI, Request, Response
from loguru import logger
from pydantic import BaseModel

from helpers import *
from models import *

# ─────────────────────────── Logging ────────────────────────────────────────
logger.remove()
LOG_FMT = (
    "<green>{time:YYYY-MM-DD HH:mm:ss.SSS}</green> | "
    "<level>{level:<8}</level> | "
    "<cyan>{extra[trace_id]}</cyan> | "
    "<magenta>PAR {extra[endpoint]}</magenta> | "
    "{message}"
)
logger.add(sys.stderr, format=LOG_FMT, level="INFO", colorize=True)
logger.add(
    "parallel.log",
    format="{time:YYYY-MM-DD HH:mm:ss.SSS} | {level} | {extra[trace_id]} | {extra[endpoint]} | {message}",
    level="INFO", rotation="10 MB", retention="7 days", compression="gz",
)
base_logger = logger.bind(trace_id="-", endpoint="-")

# ─────────────────────────── Constants ──────────────────────────────────────
DATE_FMT    = "%Y-%m-%d %H:%M:%S"
CHUNK_SIZE  = int(os.environ.get("CHUNK_SIZE",  "50000"))
MAX_WORKERS = int(os.environ.get("MAX_WORKERS", str(os.cpu_count())))


def _make_chunks(items: list, size: int) -> list:
    return [items[i: i + size] for i in range(0, len(items), size)]


# ─────────────────────────── Lifecycle ──────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    base_logger.info(
        f"PARALLEL API starting up — "
        f"ProcessPoolExecutor strategy | workers={MAX_WORKERS} chunk={CHUNK_SIZE:,}"
    )
    yield
    base_logger.info("PARALLEL API shutting down")

app = FastAPI(
    title="BlackRock API — Parallel",
    description=(
        f"ProcessPoolExecutor strategy: chunks of {CHUNK_SIZE:,} transactions "
        f"fanned out to {MAX_WORKERS} worker processes."
    ),
    lifespan=lifespan,
)

# ─────────────────────────── Tracing middleware ──────────────────────────────
@app.middleware("http")
async def tracing_middleware(request: Request, call_next):
    trace_id   = request.headers.get("X-Trace-ID", str(uuid.uuid4()))
    endpoint   = f"{request.method} {request.url.path}"
    req_logger = logger.bind(trace_id=trace_id, endpoint=endpoint)
    request.state.trace_id = trace_id
    request.state.logger   = req_logger

    client_ip = request.client.host if request.client else "unknown"
    req_logger.info(f"REQUEST client={client_ip}")

    start = time.perf_counter()
    try:
        response: Response = await call_next(request)
    except Exception as exc:
        req_logger.exception(f"UNHANDLED EXCEPTION | {exc}")
        raise

    elapsed = (time.perf_counter() - start) * 1000
    req_logger.info(f"RESPONSE status={response.status_code} latency={elapsed:.1f}ms")
    response.headers["X-Trace-ID"]   = trace_id
    response.headers["X-Strategy"]   = "parallel"
    response.headers["X-Latency-Ms"] = f"{elapsed:.2f}"
    return response


# ═══════════════════════════════════════════════════════════════════════════
#  WORKER FUNCTIONS  (module-level — required for pickle/multiprocessing)
#  These run inside subprocess workers.  No Pydantic, no loguru — plain dicts.
# ═══════════════════════════════════════════════════════════════════════════

def _parse_worker(chunk: list) -> list:
    """
    Runs in a subprocess. Receives plain dicts, returns plain dicts.
    IPC cost: chunk is pickle-serialized by the parent, sent over a pipe,
    deserialized here, processed, re-serialized, and sent back.
    """
    out = []
    for t in chunk:
        c = ceiling_100(t["amount"])
        out.append({
            "date": t["date"], "amount": t["amount"],
            "ceiling": c, "remanent": c - t["amount"],
        })
    return out


def _validate_worker(chunk: list, wage: float) -> dict:
    """
    Subprocess worker for validation.
    Duplicate detection is chunk-local; cross-chunk duplicates are
    reconciled in the main process after all futures complete.
    """
    valid, invalid, seen = [], [], set()
    for t in chunk:
        amount, ceiling, remanent, date = t["amount"], t["ceiling"], t["remanent"], t["date"]

        if amount < 0:
            invalid.append({**t, "message": "Negative amounts are not allowed"})
            continue
        if remanent > wage:
            invalid.append({**t, "message": "Remanent exceeds wage limit"})
            continue
        expected_c = ceiling_100(amount)
        if abs(ceiling - expected_c) > 0.001:
            invalid.append({**t, "message": "Invalid ceiling value"})
            continue
        expected_r = expected_c - amount
        if abs(remanent - expected_r) > 0.001:
            invalid.append({**t, "message": "Invalid remanent value"})
            continue
        key = (date, amount)
        if key in seen:
            invalid.append({**t, "message": "Duplicate transaction"})
            continue
        seen.add(key)
        valid.append(t)

    return {"valid": valid, "invalid": invalid}


def _filter_worker(chunk: list, parsed_q: list, parsed_p: list, parsed_k: list) -> dict:
    """
    Subprocess worker for filter.
    parsed_q/p/k arrive as ISO strings and are converted to datetime ONCE
    per worker call — never once per transaction.
    """
    # Convert period boundaries to datetime ONCE per worker call
    q_bounds = [
        (i, f, datetime.strptime(s, DATE_FMT), datetime.strptime(e, DATE_FMT))
        for i, f, s, e in parsed_q
    ]
    p_bounds = [
        (ex, datetime.strptime(s, DATE_FMT), datetime.strptime(e, DATE_FMT))
        for ex, s, e in parsed_p
    ]
    k_bounds = [
        (datetime.strptime(s, DATE_FMT), datetime.strptime(e, DATE_FMT))
        for s, e in parsed_k
    ]

    valid, invalid, seen = [], [], set()

    for t in chunk:
        date, amount = t["date"], t["amount"]

        if amount < 0:
            invalid.append({"date": date, "amount": amount,
                            "message": "Negative amounts are not allowed"})
            continue

        key = (date, amount)
        if key in seen:
            invalid.append({"date": date, "amount": amount,
                            "message": "Duplicate transaction"})
            continue
        seen.add(key)

        dt  = datetime.strptime(date, DATE_FMT)
        c   = ceiling_100(amount)
        rem = c - amount

        mq = [(i, f) for i, f, qs, qe in q_bounds if qs <= dt <= qe]
        if mq:
            _, chosen_f = max(mq, key=lambda x: (x[0], -x[0]))
            rem = chosen_f

        for ex, ps, pe in p_bounds:
            if ps <= dt <= pe:
                rem += ex

        in_k = any(ks <= dt <= ke for ks, ke in k_bounds)
        valid.append({
            "date": date, "amount": amount,
            "ceiling": c, "remanent": rem, "inKPeriod": in_k,
        })

    return {"valid": valid, "invalid": invalid}


# ═══════════════════════════════════════════════════════════════════════════
#  ENDPOINT 1 — parse  (PARALLEL)
# ═══════════════════════════════════════════════════════════════════════════
@app.post("/blackrock/parallel/transactions:parse", response_model=ParseResponse)
async def parse_transactions(body: ParseRequest, request: Request):
    log = request.state.logger
    n   = len(body.transactions)
    log.info(f"PARSE start | count={n} | strategy=parallel workers={MAX_WORKERS} chunk={CHUNK_SIZE:,}")
    t0 = time.perf_counter()

    # Convert to plain dicts once — no .dict() in hot loop
    txns   = [{"date": t.date, "amount": t.amount} for t in body.transactions]
    chunks = _make_chunks(txns, CHUNK_SIZE)

    t_ipc_start = time.perf_counter()
    loop = asyncio.get_event_loop()
    with ProcessPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = [loop.run_in_executor(pool, _parse_worker, c) for c in chunks]
        batches = await asyncio.gather(*futures)
    ipc_ms = (time.perf_counter() - t_ipc_start) * 1000

    flat = [item for batch in batches for item in batch]
    total_ms = (time.perf_counter() - t0) * 1000

    log.info(
        f"PARSE done | count={n} chunks={len(chunks)} "
        f"total={total_ms:.1f}ms ipc={ipc_ms:.1f}ms overhead={ipc_ms-total_ms:.1f}ms "
        f"| strategy=parallel"
    )

    return ParseResponse(
        transactions=[EnrichedTransaction(**t) for t in flat],
        meta={
            "strategy":        "parallel",
            "workers":         MAX_WORKERS,
            "chunk_size":      CHUNK_SIZE,
            "num_chunks":      len(chunks),
            "count":           n,
            "total_ms":        round(total_ms, 2),
            "ipc_ms":          round(ipc_ms, 2),
            "throughput_tps":  round(n / (total_ms / 1000)) if total_ms > 0 else 0,
        },
    )


# ═══════════════════════════════════════════════════════════════════════════
#  ENDPOINT 2 — validator  (PARALLEL)
# ═══════════════════════════════════════════════════════════════════════════
@app.post("/blackrock/parallel/transactions:validator", response_model=ValidatorResponse)
async def validate_transactions(body: ValidatorRequest, request: Request):
    log = request.state.logger
    n   = len(body.transactions)
    log.info(f"VALIDATE start | count={n} wage={body.wage} | strategy=parallel")
    t0 = time.perf_counter()

    txns   = [{"date": t.date, "amount": t.amount,
               "ceiling": t.ceiling, "remanent": t.remanent}
              for t in body.transactions]
    chunks = _make_chunks(txns, CHUNK_SIZE)

    loop = asyncio.get_event_loop()
    with ProcessPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = [loop.run_in_executor(pool, _validate_worker, c, body.wage) for c in chunks]
        batches = await asyncio.gather(*futures)

    # Reconcile cross-chunk duplicates in main process
    valid_dicts, invalid_dicts, global_seen = [], [], set()
    for batch in batches:
        for t in batch["valid"]:
            key = (t["date"], t["amount"])
            if key in global_seen:
                invalid_dicts.append({**t, "message": "Duplicate transaction"})
            else:
                global_seen.add(key)
                valid_dicts.append(t)
        invalid_dicts.extend(batch["invalid"])

    total_ms = (time.perf_counter() - t0) * 1000
    log.info(
        f"VALIDATE done | valid={len(valid_dicts)} invalid={len(invalid_dicts)} "
        f"total={total_ms:.1f}ms | strategy=parallel"
    )
    return ValidatorResponse(
        valid=[ValidatorTransaction(**t) for t in valid_dicts],
        invalid=[InvalidTransaction(**t) for t in invalid_dicts],
        meta={
            "strategy":   "parallel",
            "workers":    MAX_WORKERS,
            "chunk_size": CHUNK_SIZE,
            "num_chunks": len(chunks),
            "count":      n,
            "total_ms":   round(total_ms, 2),
            "throughput_tps": round(n / (total_ms / 1000)) if total_ms > 0 else 0,
        },
    )


# ═══════════════════════════════════════════════════════════════════════════
#  ENDPOINT 3 — filter  (PARALLEL)
# ═══════════════════════════════════════════════════════════════════════════
@app.post("/blackrock/parallel/transactions:filter", response_model=FilterResponse)
async def filter_transactions(body: FilterRequest, request: Request):
    log = request.state.logger
    n   = len(body.transactions)
    log.info(
        f"FILTER start | count={n} q={len(body.q)} p={len(body.p)} k={len(body.k)} "
        f"| strategy=parallel"
    )
    t0 = time.perf_counter()

    # Serialise period boundaries to ISO strings — workers parse them once each
    parsed_q = [(i, qp.fixed, qp.start, qp.end) for i, qp in enumerate(body.q)]
    parsed_p = [(pp.extra, pp.start, pp.end)     for pp in body.p]
    parsed_k = [(kp.start, kp.end)               for kp in body.k]

    txns   = [{"date": t.date, "amount": t.amount} for t in body.transactions]
    chunks = _make_chunks(txns, CHUNK_SIZE)

    loop = asyncio.get_event_loop()
    with ProcessPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = [
            loop.run_in_executor(pool, _filter_worker, c, parsed_q, parsed_p, parsed_k)
            for c in chunks
        ]
        batches = await asyncio.gather(*futures)

    valid_dicts, invalid_dicts, global_seen = [], [], set()
    for batch in batches:
        for t in batch["valid"]:
            key = (t["date"], t["amount"])
            if key in global_seen:
                invalid_dicts.append({
                    "date": t["date"], "amount": t["amount"],
                    "message": "Duplicate transaction",
                })
            else:
                global_seen.add(key)
                valid_dicts.append(t)
        invalid_dicts.extend(batch["invalid"])

    total_ms = (time.perf_counter() - t0) * 1000
    log.info(
        f"FILTER done | valid={len(valid_dicts)} invalid={len(invalid_dicts)} "
        f"total={total_ms:.1f}ms | strategy=parallel"
    )
    return FilterResponse(
        valid=[FilteredTransaction(**t) for t in valid_dicts],
        invalid=[FilterInvalidTransaction(**t) for t in invalid_dicts],
        meta={
            "strategy":   "parallel",
            "workers":    MAX_WORKERS,
            "chunk_size": CHUNK_SIZE,
            "num_chunks": len(chunks),
            "count":      n,
            "total_ms":   round(total_ms, 2),
            "throughput_tps": round(n / (total_ms / 1000)) if total_ms > 0 else 0,
        },
    )


if __name__ == "__main__":
    import uvicorn
    base_logger.info(f"Launching PARALLEL API on :8002 | workers={MAX_WORKERS} chunk={CHUNK_SIZE:,}")
    uvicorn.run("blackrock_parallel:app", host="0.0.0.0", port=8002, reload=False)