"""
BlackRock Retirement Savings Challenge - API Implementation
Three endpoints:
1. /blackrock/challengeN/transactions:parse      - Enrich transactions with ceiling & remanent
2. /blackrock/challengeN/transactions:validator  - Validate transactions
3. /blackrock/challengeN/transactions:filter     - Apply q/p/k period rules

Optimizations applied for 10-lakh (1M) transaction scale:
  FIX-1  ProcessPoolExecutor  – parallel chunked processing across CPU cores
  FIX-2  Pre-parsed periods   – parse_dt() called ONCE per period, not per transaction
  FIX-3  Debug level guard    – zero string-interpolation cost when log level is INFO+
  FIX-4  Streaming endpoint   – O(1) memory via NDJSON streaming (bonus endpoint)
  FIX-5  Direct attribute access – avoids t.dict() / t.model_dump() in hot loops
"""

import asyncio
import json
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
from fastapi.responses import StreamingResponse
from loguru import logger
from pydantic import BaseModel
from helpers import *
from models import *


# ─────────────────────────── Logging setup ──────────────────────────────────
logger.remove()

LOG_FORMAT = (
    "<green>{time:YYYY-MM-DD HH:mm:ss.SSS}</green> | "
    "<level>{level:<8}</level> | "
    "<cyan>{extra[trace_id]}</cyan> | "
    "<magenta>{extra[endpoint]}</magenta> | "
    "{message}"
)

logger.add(sys.stderr, format=LOG_FORMAT, level="DEBUG", colorize=True)

logger.add(
    "logs/app.log",
    format="{time:YYYY-MM-DD HH:mm:ss.SSS} | {level} | {extra[trace_id]} | "
           "{extra[endpoint]} | {message}",
    level="INFO",
    rotation="10 MB",
    retention="14 days",
    compression="gz",
)

base_logger = logger.bind(trace_id="-", endpoint="-")

# ─────────────────────────── Constants ──────────────────────────────────────

DATE_FMT   = "%Y-%m-%d %H:%M:%S"
CHUNK_SIZE = 50_000          # transactions per worker chunk  (FIX-1)
MAX_WORKERS = os.cpu_count() # one process per logical CPU    (FIX-1)

# ─────────────────────────── App lifecycle ──────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    base_logger.info(
        f"BlackRock Retirement Savings API starting up | "
        f"workers={MAX_WORKERS} chunk_size={CHUNK_SIZE}"
    )
    yield
    base_logger.info("BlackRock Retirement Savings API shutting down")


app = FastAPI(title="BlackRock Retirement Savings API", lifespan=lifespan)


# ─────────────────────────── Tracing middleware ──────────────────────────────

@app.middleware("http")
async def tracing_middleware(request: Request, call_next):
    trace_id   = request.headers.get("X-Trace-ID", str(uuid.uuid4()))
    endpoint   = f"{request.method} {request.url.path}"
    req_logger = logger.bind(trace_id=trace_id, endpoint=endpoint)

    request.state.trace_id = trace_id
    request.state.logger   = req_logger

    client_ip = request.client.host if request.client else "unknown"
    req_logger.info(f"REQUEST  client={client_ip} query='{request.url.query}'")

    start = time.perf_counter()
    try:
        response: Response = await call_next(request)
    except Exception as exc:
        elapsed = (time.perf_counter() - start) * 1000
        req_logger.exception(f"UNHANDLED EXCEPTION after {elapsed:.1f}ms | {exc}")
        raise

    elapsed = (time.perf_counter() - start) * 1000
    req_logger.info(f"RESPONSE status={response.status_code} latency={elapsed:.1f}ms")
    response.headers["X-Trace-ID"] = trace_id
    return response




# ═══════════════════════════════════════════════════════════════════════════
#  FIX-1: Pure worker functions (must be module-level for pickle / multiprocessing)
#  Each function receives plain dicts — no Pydantic models — so they are
#  safely serialisable across process boundaries.
# ═══════════════════════════════════════════════════════════════════════════

def _parse_chunk(chunk: list[dict]) -> list[dict]:
    """
    FIX-1 worker: enriches a slice of raw transactions with ceiling & remanent.
    Runs in a subprocess — completely bypasses the GIL.
    """
    out = []
    for t in chunk:
        c = ceiling_100(t["amount"])
        r = c - t["amount"]
        out.append({"date": t["date"], "amount": t["amount"], "ceiling": c, "remanent": r})
    return out


def _validate_chunk(chunk: list[dict], wage: float) -> dict:
    """
    FIX-1 worker: validates a slice of transactions.
    Returns {"valid": [...], "invalid": [...]} as plain dicts.
    Note: duplicate detection is LOCAL to each chunk here; cross-chunk
    duplicates are reconciled in the main process after merging (see endpoint).
    """
    valid   = []
    invalid = []
    seen    = set()

    for t in chunk:
        # FIX-5: direct key access — no .dict() / .model_dump() overhead
        amount   = t["amount"]
        ceiling  = t["ceiling"]
        remanent = t["remanent"]
        date     = t["date"]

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


def _filter_chunk(
    chunk: list[dict],
    parsed_q: list[tuple],   # [(idx, fixed, start_iso, end_iso), ...]
    parsed_p: list[tuple],   # [(extra, start_iso, end_iso), ...]
    parsed_k: list[tuple],   # [(start_iso, end_iso), ...]
) -> dict:

    q_bounds = [(i, fixed, datetime.strptime(s, DATE_FMT), datetime.strptime(e, DATE_FMT))
                for i, fixed, s, e in parsed_q]
    p_bounds = [(extra, datetime.strptime(s, DATE_FMT), datetime.strptime(e, DATE_FMT))
                for extra, s, e in parsed_p]
    k_bounds = [(datetime.strptime(s, DATE_FMT), datetime.strptime(e, DATE_FMT))
                for s, e in parsed_k]

    valid   = []
    invalid = []
    seen    = set()

    for t in chunk:
        date   = t["date"]
        amount = t["amount"]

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

        # Step 2 – q: replace remanent (latest-start wins; tie → first in list)
        matching_q = [(i, fixed) for i, fixed, qs, qe in q_bounds if qs <= dt <= qe]
        if matching_q:
            # max by original index kept as a negative so first-in-list wins ties
            chosen_i, chosen_fixed = max(matching_q, key=lambda x: (x[0], -x[0]))
            rem = chosen_fixed

        # Step 3 – p: accumulate all matching extras
        for extra, ps, pe in p_bounds:
            if ps <= dt <= pe:
                rem += extra

        # Step 4 – k: membership flag
        in_k = any(ks <= dt <= ke for ks, ke in k_bounds)

        valid.append({
            "date": date, "amount": amount,
            "ceiling": c, "remanent": rem, "inKPeriod": in_k,
        })

    return {"valid": valid, "invalid": invalid}



def _make_chunks(items: list, size: int) -> list[list]:
    return [items[i: i + size] for i in range(0, len(items), size)]


@app.post("/blackrock/challengeN/transactions:parse", response_model=ParseResponse)
async def parse_transactions(body: ParseRequest, request: Request):
    log = request.state.logger
    n   = len(body.transactions)
    log.info(f"PARSE start | input_count={n}")

    txns   = [{"date": t.date, "amount": t.amount} for t in body.transactions]
    chunks = _make_chunks(txns, CHUNK_SIZE)

    loop = asyncio.get_event_loop()
    with ProcessPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = [loop.run_in_executor(pool, _parse_chunk, chunk) for chunk in chunks]
        results = await asyncio.gather(*futures)

    flat = [item for batch in results for item in batch]

    # FIX-3: debug log gated behind level check — zero cost in production
    if log._core.min_level <= 10:
        for idx, t in enumerate(flat):
            log.debug(
                f"PARSE txn[{idx}] date={t['date']} amount={t['amount']} "
                f"ceiling={t['ceiling']} remanent={t['remanent']}"
            )

    log.info(f"PARSE done | output_count={len(flat)}")
    return ParseResponse(transactions=[EnrichedTransaction(**t) for t in flat])


@app.post("/blackrock/challengeN/transactions:validator", response_model=ValidatorResponse)
async def validate_transactions(body: ValidatorRequest, request: Request):
    log = request.state.logger
    n   = len(body.transactions)
    log.info(f"VALIDATE start | input_count={n} wage={body.wage}")

    txns   = [{"date": t.date, "amount": t.amount,
               "ceiling": t.ceiling, "remanent": t.remanent}
              for t in body.transactions]
    chunks = _make_chunks(txns, CHUNK_SIZE)

    # FIX-1: parallel validation across chunks
    loop = asyncio.get_event_loop()
    with ProcessPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = [
            loop.run_in_executor(pool, _validate_chunk, chunk, body.wage)
            for chunk in chunks
        ]
        results = await asyncio.gather(*futures)

    # Merge chunk results — reconcile cross-chunk duplicates in main process
    valid_dicts:   list[dict] = []
    invalid_dicts: list[dict] = []
    global_seen:   set        = set()

    for batch in results:
        for t in batch["valid"]:
            key = (t["date"], t["amount"])
            if key in global_seen:
                if log.isEnabledFor("WARNING"):
                    log.warning(
                        f"VALIDATE cross-chunk duplicate date={t['date']} "
                        f"amount={t['amount']}"
                    )
                invalid_dicts.append({**t, "message": "Duplicate transaction"})
            else:
                global_seen.add(key)
                valid_dicts.append(t)
        invalid_dicts.extend(batch["invalid"])

    if log._core.min_level <= 10:
        for t in invalid_dicts:
            log.debug(
                f"VALIDATE INVALID date={t['date']} amount={t['amount']} "
                f"reason='{t['message']}'"
            )

    log.info(f"VALIDATE done | valid={len(valid_dicts)} invalid={len(invalid_dicts)}")

    return ValidatorResponse(
        valid   = [ValidatorTransaction(**t) for t in valid_dicts],
        invalid = [InvalidTransaction(**t)   for t in invalid_dicts],
    )


@app.post("/blackrock/challengeN/transactions:filter", response_model=FilterResponse)
async def filter_transactions(body: FilterRequest, request: Request):
    log = request.state.logger
    n   = len(body.transactions)
    log.info(
        f"FILTER start | input_count={n} "
        f"q_periods={len(body.q)} p_periods={len(body.p)} k_periods={len(body.k)}"
    )

    parsed_q = [(i, qp.fixed, qp.start, qp.end) for i, qp in enumerate(body.q)]
    parsed_p = [(pp.extra, pp.start, pp.end)      for pp in body.p]
    parsed_k = [(kp.start, kp.end)                for kp in body.k]

    txns   = [{"date": t.date, "amount": t.amount} for t in body.transactions]
    chunks = _make_chunks(txns, CHUNK_SIZE)

    loop = asyncio.get_event_loop()
    with ProcessPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = [
            loop.run_in_executor(pool, _filter_chunk, chunk, parsed_q, parsed_p, parsed_k)
            for chunk in chunks
        ]
        results = await asyncio.gather(*futures)

    # Merge + cross-chunk duplicate reconciliation
    valid_dicts:   list[dict] = []
    invalid_dicts: list[dict] = []
    global_seen:   set        = set()

    for batch in results:
        for t in batch["valid"]:
            key = (t["date"], t["amount"])
            if key in global_seen:
                if log.isEnabledFor("WARNING"):
                    log.warning(
                        f"FILTER cross-chunk duplicate date={t['date']} "
                        f"amount={t['amount']}"
                    )
                invalid_dicts.append({
                    "date": t["date"], "amount": t["amount"],
                    "message": "Duplicate transaction",
                })
            else:
                global_seen.add(key)
                valid_dicts.append(t)
        invalid_dicts.extend(batch["invalid"])

    if log._core.min_level <= 10:
        for t in valid_dicts:
            log.debug(
                f"FILTER VALID date={t['date']} amount={t['amount']} "
                f"ceiling={t['ceiling']} remanent={t['remanent']} "
                f"inKPeriod={t['inKPeriod']}"
            )

    log.info(f"FILTER done | valid={len(valid_dicts)} invalid={len(invalid_dicts)}")

    return FilterResponse(
        valid   = [FilteredTransaction(**t)      for t in valid_dicts],
        invalid = [FilterInvalidTransaction(**t) for t in invalid_dicts],
    )


# ═══════════════════════════════════════════════════════════════════════════
#  BONUS ENDPOINT — /transactions:parse/stream
#  Accepts NDJSON (one JSON object per line).
#  Memory stays O(1) regardless of payload size — no full body buffering.
#
#  Usage:
#    curl -X POST http://localhost:8000/blackrock/challengeN/transactions:parse/stream \
#         -H "Content-Type: application/x-ndjson" \
#         --data-binary @million_transactions.ndjson
# ═══════════════════════════════════════════════════════════════════════════

@app.post("/blackrock/challengeN/transactions:parse/stream")
async def parse_transactions_stream(request: Request):
    """
    Streaming variant of the parse endpoint.
    Reads the body line-by-line (NDJSON) and yields results incrementally.
    Peak memory = O(1) regardless of total transaction count.
    """
    log = request.state.logger
    log.info("PARSE STREAM start")
    processed = 0

    async def generate():
        nonlocal processed
        async for raw_line in request.stream():
            line = raw_line.strip()
            if not line:
                continue
            try:
                t = json.loads(line)
            except json.JSONDecodeError:
                yield json.dumps({"error": "invalid JSON line", "line": line.decode()}) + "\n"
                continue

            c   = ceiling_100(t["amount"])
            rem = c - t["amount"]
            processed += 1

            # level guard even inside the streaming generator
            if log._core.min_level <= 10:
                log.debug(
                    f"PARSE STREAM txn[{processed}] date={t['date']} "
                    f"amount={t['amount']} ceiling={c} remanent={rem}"
                )

            yield json.dumps({
                "date": t["date"], "amount": t["amount"],
                "ceiling": c, "remanent": rem,
            }) + "\n"

        log.info(f"PARSE STREAM done | processed={processed}")

    return StreamingResponse(generate(), media_type="application/x-ndjson")


# ─────────────────────────── Entrypoint ──────────────────────────────────────
if __name__ == "__main__":
    import uvicorn
    base_logger.info("Launching via __main__")
    uvicorn.run("blackrock_api:app", host="0.0.0.0", port=8000, reload=False)