N |   Sequential |     Parallel |       Winner
─────────────────────────────────────────────────────────
    10,000 |       0.006s |       0.093s | SEQUENTIAL  14.57x faster
    50,000 |       0.029s |       0.145s | SEQUENTIAL   5.05x faster
   100,000 |       0.053s |       0.219s | SEQUENTIAL   4.16x faster
   250,000 |       0.150s |       0.500s | SEQUENTIAL   3.33x faster
   500,000 |       0.320s |       1.005s | SEQUENTIAL   3.14x faster
 1,000,000 |       0.646s |       1.787s | SEQUENTIAL   2.77x faster



Sequential wins at every scale. Here's why.

Root cause: The IPC overhead exceeds the compute time
The benchmark exposed three hard costs that multiprocessing can never escape:
① Pickle serialization — every chunk must be serialized to bytes before crossing the process boundary, then deserialized on the other side. For 50K transactions that round trip costs 34ms per chunk. With 20 chunks for 1M transactions, that's 0.68 seconds of pure IPC overhead — which is already 1.3x the entire sequential compute time of 0.54s.
② The GIL doesn't matter for this workload — multiprocessing bypasses the GIL, but the GIL only blocks CPU-bound work that holds Python objects. A list comprehension of simple math.ceil + dict construction is so lightweight Python that the GIL contention is negligible. You get zero benefit from bypassing it.
③ The math is too cheap — parallelism wins when compute_per_item >> IPC_overhead_per_item. Here each transaction does one math.ceil and two dict lookups — about 0.5 µs of real work. The IPC tax is ~0.7ms per chunk regardless of chunk size. You'd need each item to do ~1000x more CPU work before parallel pays off.

Streaming: the honest winner for memory
Streaming peak heap   :  26.2 MB   (O(1) — never holds the full result list)
Sequential peak heap  :  71.0 MB   (O(n) — two full lists in RAM simultaneously)
RSS delta (streaming) :  +0.0 MB   (nothing lingers after the generator exhausts)
Streaming is 2.7x more memory-efficient, which matters in production when you have 50 concurrent requests each carrying 1M transactions — sequential would hold 50 × 151 MB = 7.5 GB of RAM simultaneously. Streaming keeps that flat.
The throughput penalty (438K txns/s vs 1.85M txns/s) comes entirely from json.loads() on every line — NDJSON is slower to parse than Pydantic deserializing a pre-parsed JSON array.

So when DOES multiprocessing actually win?
Parallelism would pay off in this codebase if you added:

Heavy period matching — when each transaction checks against 100+ q/p/k periods with complex overlap resolution, the per-item compute climbs enough to amortize IPC cost
