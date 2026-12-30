"""Experiment 2 - backpressure: throughput and consumer lag versus the number of extractor workers,
for several LLM rate limits, in three modes:

  local        the LLM serves MOCK_CONCURRENCY requests at once, others queue (a local GPU)
  api          the LLM accepts MOCK_RPM requests per minute and answers HTTP 429 above that;
               the extractor retries with exponential backoff (a hosted API with a quota)
  api_limited  as api, plus the shared client-side rate limiter set to the same RPM

Each run sends the same number of chunks (keyed by chunk, so they spread over all partitions),
with a fixed mock latency so that runs are comparable. The cache is off: every chunk calls the LLM.

Usage:  .venv/bin/python experiments/backpressure.py                 # full grid, 3 repetitions
        .venv/bin/python experiments/backpressure.py --quick         # 1 repetition, 2 worker counts
"""
import argparse
import time

from common import hardware, load, log, mock_stats, reset, restore_defaults, save, start, summary, wait_done

LEVELS = {"local": [1, 2, 4], "api": [60, 120, 240], "api_limited": [60, 120, 240]}


def config(mode: str, level: int, latency_ms: int) -> dict:
    base = {"USE_CACHE": "0", "MOCK_LATENCY_MS": latency_ms, "MOCK_JITTER": "0.3"}
    if mode == "local":
        return base | {"MOCK_CONCURRENCY": level}
    api = base | {"MOCK_CONCURRENCY": 32, "MOCK_RPM": level, "MOCK_BURST": 5}
    return api | ({"LLM_RATE_LIMIT_RPM": level, "LLM_BURST": 5} if mode == "api_limited" else {})


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--modes", default="local,api,api_limited")
    ap.add_argument("--workers", default="1,2,4,8")
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--chunks", type=int, default=120)
    ap.add_argument("--latency-ms", type=int, default=600, help="mock latency per request")
    ap.add_argument("--quick", action="store_true", help="1 repetition, workers 1 and 4")
    args = ap.parse_args()
    if args.quick:
        args.reps, args.workers = 1, "1,4"

    modes = args.modes.split(",")
    workers = [int(w) for w in args.workers.split(",")]
    grid = [(m, lv, w, r) for m in modes for lv in LEVELS[m] for w in workers for r in range(args.reps)]
    log(f"{len(grid)} runs of {args.chunks} chunks")
    runs, t0 = [], time.time()
    for i, (mode, level, w, rep) in enumerate(grid, 1):
        reset()
        start(config(mode, level, args.latency_ms), extractors=w)
        expected = load(max_chunks=args.chunks, key_by="chunk")
        res = wait_done(expected, timeout=1800, interval=1.5)
        last = res["samples"][-1] if res["samples"] else {}
        run = {"mode": mode, "level": level, "workers": w, "rep": rep, "chunks": expected,
               "duration_s": res["duration_s"], "timed_out": res["timed_out"],
               "throughput_per_min": round(60 * expected / res["duration_s"], 2) if res["duration_s"] else None,
               "max_lag": max((smp["lag"]["chunks"] for smp in res["samples"]), default=0),
               "llm_calls": last.get("llm_calls"), "llm_429": last.get("llm_429"), "llm_errors": last.get("llm_errors"),
               "ratelimit_wait_s": round(last.get("ratelimit_wait_ms", 0) / 1000, 1),
               "mock": mock_stats().get("stats"), "samples": res["samples"]}
        runs.append(run)
        eta = (time.time() - t0) / i * (len(grid) - i) / 60
        log(f"[{i}/{len(grid)}] {mode} level={level} workers={w} rep={rep}: {run['throughput_per_min']} chunks/min, "
            f"429={run['llm_429']}, max lag={run['max_lag']}  (ETA {eta:.0f} min)")
        save("backpressure", {"hardware": hardware(), "latency_ms": args.latency_ms, "runs": runs})

    # aggregate per (mode, level, workers)
    agg = {}
    for r in runs:
        agg.setdefault(f"{r['mode']}|{r['level']}|{r['workers']}", []).append(r)
    table = [{"mode": k.split("|")[0], "level": int(k.split("|")[1]), "workers": int(k.split("|")[2]),
              "throughput_per_min": summary([x["throughput_per_min"] for x in v]),
              "max_lag": summary([x["max_lag"] for x in v]), "llm_429": summary([x["llm_429"] for x in v])}
             for k, v in agg.items()]
    save("backpressure", {"hardware": hardware(), "latency_ms": args.latency_ms, "runs": runs, "table": table})
    restore_defaults()


if __name__ == "__main__":
    main()
