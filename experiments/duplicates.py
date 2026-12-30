"""Experiment 3 - duplicates: every combination of the two idempotency mechanisms under injected
failures, compared with a failure-free reference graph.

  cache       stored LLM outputs reused on redelivery (USE_CACHE)
  idempotent  deterministic ids + MERGE in the writer (IDEMPOTENT_WRITES)

Failures: each worker crashes with probability CRASH_PROB per message right before committing its
offset, and every --kill-every seconds a random worker container is SIGKILLed.
Non-determinism: the mock LLM answers the FIRST request for a chunk with the recorded response, but a
repeated request (a redelivery) is perturbed with probability MOCK_VARIATION. So any difference from
the reference graph is caused by reprocessing, not by chance.

Measured per run: extra nodes and edges (consistency checks), facts/entities that differ from the
reference graph, LLM calls, redeliveries.

Usage:  .venv/bin/python experiments/duplicates.py [--reps 3] [--reports 12]
"""
import common  # noqa: F401  (must come first: puts tools/ on sys.path)
import argparse
import time

from check_consistency import check
from common import (compare_graphs, export_graph, hardware, kill_random_worker, load, log, mock_stats,
                    reset, restore_defaults, save, start, summary, wait_done)
from status import collect

COMBOS = [(True, True), (True, False), (False, True), (False, False)]   # (cache, idempotent)


def run_once(cfg: dict, reports: int, extractors: int, kill_every: float) -> dict:
    reset(flush_cache=True)               # every run starts with an empty LLM cache
    start(cfg, extractors=extractors)
    expected = load(limit=reports)
    kills, last = {"n": 0}, {"t": 0.0}

    def tick(t, d):
        busy = any(v["lag"] for v in d["stages"].values())
        if kill_every and busy and t - last["t"] >= kill_every:
            if kill_random_worker(["extractor", "validator", "writer"]):
                kills["n"] += 1
            last["t"] = t

    res = wait_done(expected, timeout=3600, on_tick=tick)
    st, graph = collect(), export_graph()
    m = st["metrics"]
    return {"chunks": expected, "duration_s": res["duration_s"], "timed_out": res["timed_out"],
            "kills": kills["n"], "crashes": {k[8:]: int(v) for k, v in m.items() if k.startswith("crashes_")},
            "chunks_processed": int(m.get("chunks_processed", 0)), "llm_calls": int(m.get("llm_calls", 0)),
            "graph_counts": st["graph"], "consistency": check(), "mock": mock_stats().get("stats"), "_graph": graph}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--reports", type=int, default=12, help="first N reports of the manifest")
    ap.add_argument("--extractors", type=int, default=2)
    ap.add_argument("--crash-prob", type=float, default=0.05)
    ap.add_argument("--kill-every", type=float, default=10)
    ap.add_argument("--variation", type=float, default=0.5)
    args = ap.parse_args()

    common = {"MOCK_LATENCY_MS": 150, "MOCK_CONCURRENCY": 4,
              "MOCK_VARIATION": args.variation, "MOCK_VARIATION_MODE": "retries"}

    log("reference run: no failures, all protections on")
    ref = run_once(common, args.reports, args.extractors, kill_every=0)
    reference = ref.pop("_graph")
    log(f"  reference graph {ref['graph_counts']}")

    runs, t0 = [], time.time()
    grid = [(c, i, r) for c, i in COMBOS for r in range(args.reps)]
    for n, (cache, idem, rep) in enumerate(grid, 1):
        cfg = common | {"USE_CACHE": int(cache), "IDEMPOTENT_WRITES": int(idem), "CRASH_PROB": args.crash_prob}
        run = run_once(cfg, args.reports, args.extractors, args.kill_every)
        run.update({"cache": cache, "idempotent": idem, "rep": rep,
                    "vs_reference": compare_graphs(run.pop("_graph"), reference),
                    "redeliveries": run["chunks_processed"] - run["chunks"]})
        runs.append(run)
        c = run["consistency"]
        log(f"[{n}/{len(grid)}] cache={cache} idempotent={idem} rep={rep}: kills={run['kills']} crashes={run['crashes']} "
            f"LLM calls={run['llm_calls']}/{run['chunks']} dup facts={c['duplicate_facts']} dup edges={c['duplicate_edges']} "
            f"vs ref={run['vs_reference']}  (ETA {(time.time() - t0) / n * (len(grid) - n) / 60:.0f} min)")
        save("duplicates", {"hardware": hardware(), "args": vars(args), "reference": ref, "runs": runs})

    table = []
    for cache, idem in COMBOS:
        rs = [r for r in runs if r["cache"] == cache and r["idempotent"] == idem]
        table.append({"cache": cache, "idempotent": idem,
                      **{k: summary([r["consistency"][k] for r in rs])
                         for k in ("duplicate_facts", "duplicate_evidence", "duplicate_edges", "duplicate_entities")},
                      "extra_facts": summary([r["vs_reference"]["extra_facts"] for r in rs]),
                      "missing_facts": summary([r["vs_reference"]["missing_facts"] for r in rs]),
                      "extra_entities": summary([r["vs_reference"]["extra_entities"] for r in rs]),
                      "llm_calls_per_chunk": summary([r["llm_calls"] / r["chunks"] for r in rs]),
                      "redeliveries": summary([r["redeliveries"] for r in rs]),
                      "identical_to_reference": sum(r["vs_reference"]["identical"] for r in rs)})
    save("duplicates", {"hardware": hardware(), "args": vars(args), "reference": ref, "runs": runs, "table": table})
    restore_defaults()


if __name__ == "__main__":
    main()
