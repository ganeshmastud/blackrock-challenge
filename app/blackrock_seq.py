

import math
import sys
import time
import uuid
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
    "<magenta>SEQ {extra[endpoint]}</magenta> | "
    "{message}"
)
logger.add(sys.stderr, format=LOG_FMT, level="INFO", colorize=True)
logger.add(
    "sequential.log",
    format="{time:YYYY-MM-DD HH:mm:ss.SSS} | {level} | {extra[trace_id]} | {extra[endpoint]} | {message}",
    level="INFO", rotation="10 MB", retention="7 days", compression="gz",
)
base_logger = logger.bind(trace_id="-", endpoint="-")

# ─────────────────────────── Constants ──────────────────────────────────────
DATE_FMT = "%Y-%m-%d %H:%M:%S"

# ─────────────────────────── Lifecycle ──────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    base_logger.info("SEQUENTIAL API starting up — single-threaded for-loop strategy")
    yield
    base_logger.info("SEQUENTIAL API shutting down")

app = FastAPI(
    title="BlackRock API — Sequential",
    description="Baseline: processes every transaction in a single Python for-loop.",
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
    response.headers["X-Trace-ID"]    = trace_id
    response.headers["X-Strategy"]    = "sequential"
    response.headers["X-Latency-Ms"]  = f"{elapsed:.2f}"
    return response



@app.post("/blackrock/sequential/transactions:parse", response_model=ParseResponse)
def parse_transactions(body: ParseRequest, request: Request):
    log = request.state.logger
    n   = len(body.transactions)
    log.info(f"PARSE start | count={n} | strategy=sequential")
    t0  = time.perf_counter()

    result = []
    # ── THE SEQUENTIAL CORE: one transaction, one iteration ─────────────────
    for t in body.transactions:
        c = ceiling_100(t.amount)
        r = c - t.amount
        result.append(EnrichedTransaction(date=t.date, amount=t.amount, ceiling=c, remanent=r))
    # ────────────────────────────────────────────────────────────────────────

    elapsed_ms = (time.perf_counter() - t0) * 1000
    log.info(f"PARSE done | count={n} | compute={elapsed_ms:.1f}ms | strategy=sequential")

    return ParseResponse(
        transactions=result,
        meta={
            "strategy":        "sequential",
            "count":           n,
            "compute_ms":      round(elapsed_ms, 2),
            "throughput_tps":  round(n / (elapsed_ms / 1000)) if elapsed_ms > 0 else 0,
        },
    )


# ═══════════════════════════════════════════════════════════════════════════
#  ENDPOINT 2 — validator  (SEQUENTIAL)
# ═══════════════════════════════════════════════════════════════════════════
@app.post("/blackrock/sequential/transactions:validator", response_model=ValidatorResponse)
def validate_transactions(body: ValidatorRequest, request: Request):
    log = request.state.logger
    n   = len(body.transactions)
    log.info(f"VALIDATE start | count={n} wage={body.wage} | strategy=sequential")
    t0  = time.perf_counter()

    valid:   List[ValidatorTransaction] = []
    invalid: List[InvalidTransaction]   = []
    seen:    set                        = set()

    # ── SEQUENTIAL CORE ──────────────────────────────────────────────────────
    for t in body.transactions:
        if t.amount < 0:
            invalid.append(InvalidTransaction(
                date=t.date, amount=t.amount, ceiling=t.ceiling,
                remanent=t.remanent, message="Negative amounts are not allowed",
            ))
            continue

        if t.remanent > body.wage:
            invalid.append(InvalidTransaction(
                date=t.date, amount=t.amount, ceiling=t.ceiling,
                remanent=t.remanent, message="Remanent exceeds wage limit",
            ))
            continue

        expected_c = ceiling_100(t.amount)
        if abs(t.ceiling - expected_c) > 0.001:
            invalid.append(InvalidTransaction(
                date=t.date, amount=t.amount, ceiling=t.ceiling,
                remanent=t.remanent, message="Invalid ceiling value",
            ))
            continue

        expected_r = expected_c - t.amount
        if abs(t.remanent - expected_r) > 0.001:
            invalid.append(InvalidTransaction(
                date=t.date, amount=t.amount, ceiling=t.ceiling,
                remanent=t.remanent, message="Invalid remanent value",
            ))
            continue

        key = (t.date, t.amount)
        if key in seen:
            invalid.append(InvalidTransaction(
                date=t.date, amount=t.amount, ceiling=t.ceiling,
                remanent=t.remanent, message="Duplicate transaction",
            ))
            continue
        seen.add(key)
        valid.append(t)
    # ─────────────────────────────────────────────────────────────────────────

    elapsed_ms = (time.perf_counter() - t0) * 1000
    log.info(
        f"VALIDATE done | valid={len(valid)} invalid={len(invalid)} "
        f"compute={elapsed_ms:.1f}ms | strategy=sequential"
    )
    return ValidatorResponse(
        valid=valid, invalid=invalid,
        meta={
            "strategy":   "sequential",
            "count":      n,
            "compute_ms": round(elapsed_ms, 2),
            "throughput_tps": round(n / (elapsed_ms / 1000)) if elapsed_ms > 0 else 0,
        },
    )


# ═══════════════════════════════════════════════════════════════════════════
#  ENDPOINT 3 — filter  (SEQUENTIAL)
# ═══════════════════════════════════════════════════════════════════════════
@app.post("/blackrock/sequential/transactions:filter", response_model=FilterResponse)
def filter_transactions(body: FilterRequest, request: Request):
    log = request.state.logger
    n   = len(body.transactions)
    log.info(
        f"FILTER start | count={n} q={len(body.q)} p={len(body.p)} k={len(body.k)} "
        f"| strategy=sequential"
    )
    t0 = time.perf_counter()

    valid:   List[FilteredTransaction]      = []
    invalid: List[FilterInvalidTransaction] = []
    seen:    set                            = set()

    # ── PRE-PARSE period boundaries ONCE (shared optimisation, keeps it fair) ─
    q_bounds = [(i, qp.fixed, parse_dt(qp.start), parse_dt(qp.end))
                for i, qp in enumerate(body.q)]
    p_bounds = [(pp.extra, parse_dt(pp.start), parse_dt(pp.end)) for pp in body.p]
    k_bounds = [(parse_dt(kp.start), parse_dt(kp.end)) for kp in body.k]

    # ── SEQUENTIAL CORE ──────────────────────────────────────────────────────
    for t in body.transactions:
        if t.amount < 0:
            invalid.append(FilterInvalidTransaction(
                date=t.date, amount=t.amount,
                message="Negative amounts are not allowed",
            ))
            continue

        key = (t.date, t.amount)
        if key in seen:
            invalid.append(FilterInvalidTransaction(
                date=t.date, amount=t.amount, message="Duplicate transaction",
            ))
            continue
        seen.add(key)

        dt  = parse_dt(t.date)
        c   = ceiling_100(t.amount)
        rem = c - t.amount

        # Step 2 – q: replace remanent (latest-start wins; tie → first in list)
        mq = [(i, f) for i, f, qs, qe in q_bounds if qs <= dt <= qe]
        if mq:
            _, chosen_f = max(mq, key=lambda x: (x[0], -x[0]))
            rem = chosen_f

        # Step 3 – p: accumulate all matching extras
        for extra, ps, pe in p_bounds:
            if ps <= dt <= pe:
                rem += extra

        # Step 4 – k: membership flag
        in_k = any(ks <= dt <= ke for ks, ke in k_bounds)

        valid.append(FilteredTransaction(
            date=t.date, amount=t.amount,
            ceiling=c, remanent=rem, inKPeriod=in_k,
        ))
    # ─────────────────────────────────────────────────────────────────────────

    elapsed_ms = (time.perf_counter() - t0) * 1000
    log.info(
        f"FILTER done | valid={len(valid)} invalid={len(invalid)} "
        f"compute={elapsed_ms:.1f}ms | strategy=sequential"
    )
    return FilterResponse(
        valid=valid, invalid=invalid,
        meta={
            "strategy":   "sequential",
            "count":      n,
            "compute_ms": round(elapsed_ms, 2),
            "throughput_tps": round(n / (elapsed_ms / 1000)) if elapsed_ms > 0 else 0,
        },
    )


if __name__ == "__main__":
    import uvicorn
    base_logger.info("Launching SEQUENTIAL API on :8001")
    uvicorn.run("blackrock_sequential:app", host="0.0.0.0", port=8001, reload=False)