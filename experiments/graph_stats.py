"""Experiment 1 - graph statistics: ingest the whole corpus (mock LLM, no failures) and count
nodes and edges per type, facts per report and the share of rejected facts.

The run is repeated (default 3x); the graph must come out identical every time, which is also
a check of determinism. The graph of the first run is saved as the reference graph.

Usage:  .venv/bin/python experiments/graph_stats.py [--reps 3]
"""
import common  # noqa: F401  (must come first: puts tools/ on sys.path)
import argparse
import statistics

from common import (FAST, compare_graphs, export_graph, hardware, load, log, mock_stats, reset,
                    restore_defaults, save, start, summary, wait_done)
from dlq_summary import summarize
from neo4j import GraphDatabase
from pipeline.config import settings as s
from status import collect

QUERIES = {
    "nodes_by_label": "MATCH (n) RETURN labels(n)[0] AS k, count(*) AS v ORDER BY v DESC",
    "entities_by_type": "MATCH (e:Entity) RETURN e.type AS k, count(*) AS v ORDER BY v DESC",
    "edges_by_type": "MATCH ()-[r]->() RETURN type(r) AS k, count(*) AS v ORDER BY v DESC",
    "facts_by_predicate": "MATCH (f:Fact) RETURN f.predicate AS k, count(*) AS v ORDER BY v DESC",
}
FACTS_PER_REPORT = """
MATCH (r:Report)<-[:PART_OF]-(:Chunk)<-[:FROM]-(:Evidence)-[:SUPPORTS]->(f:Fact)
RETURN r.id AS report, count(DISTINCT f) AS facts"""
TOP_ENTITIES = """
MATCH (e:Entity)<-[:SUBJECT|OBJECT]-(f:Fact)
RETURN e.name AS name, e.type AS type, count(DISTINCT f) AS facts ORDER BY facts DESC LIMIT 15"""


def graph_tables() -> dict:
    with GraphDatabase.driver(s.neo4j_uri, auth=(s.neo4j_user, s.neo4j_password)) as d:
        out = {name: {r["k"]: r["v"] for r in d.execute_query(q).records} for name, q in QUERIES.items()}
        per_report = [r["facts"] for r in d.execute_query(FACTS_PER_REPORT).records]
        out["top_entities"] = [dict(r) for r in d.execute_query(TOP_ENTITIES).records]
    out["facts_per_report"] = {"reports_with_facts": len(per_report), "mean": round(statistics.mean(per_report), 2),
                               "median": statistics.median(per_report), "min": min(per_report), "max": max(per_report)}
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--extractors", type=int, default=4)
    args = ap.parse_args()

    runs, reference = [], None
    for rep in range(args.reps):
        log(f"run {rep + 1}/{args.reps}: whole corpus, mock LLM, no failures")
        reset()
        start(FAST, extractors=args.extractors)
        expected = load()
        res = wait_done(expected, timeout=3 * 3600)
        st, dlq = collect(), summarize()
        valid_msgs = st["stages"]["valid-facts"]["messages"]
        graph = export_graph()
        if reference is None:
            reference = graph
            save("reference_graph_full", graph)
        run = {"rep": rep, "chunks": expected, "duration_s": res["duration_s"], "timed_out": res["timed_out"],
               "graph": st["graph"], "tables": graph_tables(),
               "raw_facts": valid_msgs + dlq["distinct"], "valid_facts": valid_msgs,
               "rejected_distinct": dlq["distinct"], "rejected_by_reason": dlq["by_reason"],
               "rejected_share": round(dlq["distinct"] / max(valid_msgs + dlq["distinct"], 1), 4),
               "mock": mock_stats().get("stats"), "same_as_first_run": compare_graphs(graph, reference)}
        runs.append(run)
        log(f"  {expected} chunks in {res['duration_s']} s, graph {st['graph']}, rejected {run['rejected_share']:.1%}, "
            f"identical to run 1: {run['same_as_first_run']['identical']}")

    save("graph_stats", {"hardware": hardware(), "config": FAST | {"extractors": args.extractors}, "runs": runs,
                         "duration_s": summary([r["duration_s"] for r in runs])})
    restore_defaults()


if __name__ == "__main__":
    main()
