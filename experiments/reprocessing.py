"""Experiment 4 - reprocessing: rebuild the graph after a change of the validator rules (r1 -> r2)
by replaying `raw-facts` from offset 0, without calling the LLM again.

  1. build the graph from the whole corpus with rules r1
  2. rebuild (repeated --reps times): stop validator + writer, recreate valid-facts and dlq,
     drop their consumer groups (they restart from the earliest offset), empty the graph,
     start validator + writer with rules r2 and wait until raw-facts is fully consumed
  3. build a clean graph from scratch with r2 (all topics new) and compare it with the rebuilt one

Measured: rebuild time, LLM calls during the rebuild (must be 0), consistency checks, and whether
the rebuilt graph is identical to the clean r2 build. The r1 -> r2 difference is reported too.

Usage:  .venv/bin/python experiments/reprocessing.py [--reps 3]
"""
import common  # noqa: F401  (must come first: puts tools/ on sys.path)
import argparse
import os

from check_consistency import check
from common import (BASE_ENV, FAST, clean_graph, compare_graphs, delete_groups, export_graph, hardware, load,
                    log, recreate_topics, reset, restore_defaults, save, sh, start, summary, wait_done)
from dlq_summary import summarize
from status import collect


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--extractors", type=int, default=4)
    args = ap.parse_args()

    log("1) initial build with rules r1")
    reset()
    start(FAST | {"RULES_VERSION": "r1"}, extractors=args.extractors)
    expected = load()
    first = wait_done(expected, timeout=3 * 3600)
    g_r1, dlq_r1 = export_graph(), summarize()
    build = {"duration_s": first["duration_s"], "graph": collect()["graph"], "rejected_distinct": dlq_r1["distinct"]}
    log(f"  built in {first['duration_s']} s: {build['graph']}")

    rebuilds = []
    for rep in range(args.reps):
        log(f"2) rebuild {rep + 1}/{args.reps} with rules r2 from raw-facts")
        sh(["docker", "compose", "stop", "validator", "writer"])
        recreate_topics(["valid-facts", "dlq"])
        delete_groups(["validator", "writer"])
        clean_graph()
        llm_before = collect()["metrics"].get("llm_calls", 0)
        env = os.environ.copy() | BASE_ENV | {k: str(v) for k, v in FAST.items()} | {"RULES_VERSION": "r2"}
        sh(["docker", "compose", "up", "-d", "--force-recreate", "validator", "writer"], env=env)
        res = wait_done(expected, timeout=3 * 3600)
        st = collect()
        if st["graph"]["facts"] == 0:
            raise RuntimeError("rebuild produced an empty graph: raw-facts were not replayed")
        g_rebuilt = export_graph()
        rebuilds.append({"rep": rep, "duration_s": res["duration_s"], "timed_out": res["timed_out"],
                         "llm_calls_during_rebuild": int(st["metrics"].get("llm_calls", 0) - llm_before),
                         "graph": st["graph"], "consistency": check(), "rejected_distinct": summarize()["distinct"]})
        log(f"  rebuilt in {res['duration_s']} s, LLM calls {rebuilds[-1]['llm_calls_during_rebuild']}, "
            f"consistency {rebuilds[-1]['consistency']}")

    log("3) clean build from scratch with rules r2")
    reset()
    start(FAST | {"RULES_VERSION": "r2"}, extractors=args.extractors)
    load()
    clean = wait_done(expected, timeout=3 * 3600)
    g_clean = export_graph()

    result = {"hardware": hardware(), "chunks": expected, "initial_build_r1": build, "rebuilds_r2": rebuilds,
              "rebuild_time_s": summary([r["duration_s"] for r in rebuilds]),
              "clean_build_r2": {"duration_s": clean["duration_s"], "graph": collect()["graph"]},
              "rebuilt_vs_clean_r2": compare_graphs(g_rebuilt, g_clean),
              "r2_vs_r1": compare_graphs(g_rebuilt, g_r1)}
    log(f"rebuilt graph identical to clean r2 build: {result['rebuilt_vs_clean_r2']['identical']}; "
        f"r2 vs r1: {result['r2_vs_r1']}")
    save("reprocessing", result)
    restore_defaults()


if __name__ == "__main__":
    main()
