"""Graph consistency checks. Every check counts EXTRA copies, so a healthy graph gives 0 everywhere.

  duplicate_entities       same type + name stored as more than one Entity node (techniques are
                           compared by ATT&CK id: different sub-techniques may share a name,
                           e.g. "Domains" T1583.001 and T1584.001)
  duplicate_facts          same (subject, predicate, object) stored as more than one Fact node
  duplicate_evidence       same fact + chunk + quote stored more than once (= reprocessed message)
  duplicate_edges          same direct edge between two entities stored more than once
  facts_without_evidence   facts with no provenance

Usage:  .venv/bin/python tools/check_consistency.py      (exit code 1 if any violation)
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from neo4j import GraphDatabase  # noqa: E402

from pipeline.config import settings as s  # noqa: E402

CHECKS = {
    "duplicate_entities": """
        MATCH (e:Entity)
        WITH e.type AS t, coalesce(e.attack_id, toLower(trim(e.name))) AS key, count(*) AS n WHERE n > 1
        RETURN sum(n - 1) AS v""",
    "duplicate_facts": """
        MATCH (s:Entity)<-[:SUBJECT]-(f:Fact)-[:OBJECT]->(o:Entity)
        WITH s.id AS s, f.predicate AS p, o.id AS o, count(f) AS n WHERE n > 1
        RETURN sum(n - 1) AS v""",
    "duplicate_evidence": """
        MATCH (c:Chunk)<-[:FROM]-(ev:Evidence)-[:SUPPORTS]->(f:Fact),
              (s:Entity)<-[:SUBJECT]-(f)-[:OBJECT]->(o:Entity)
        WITH s.id AS s, f.predicate AS p, o.id AS o, c.id AS c, ev.quote AS q, count(ev) AS n WHERE n > 1
        RETURN sum(n - 1) AS v""",
    "duplicate_edges": """
        MATCH (a:Entity)-[r]->(b:Entity)
        WITH a, b, type(r) AS t, count(r) AS n WHERE n > 1
        RETURN sum(n - 1) AS v""",
    "facts_without_evidence": """
        MATCH (f:Fact) WHERE NOT (f)<-[:SUPPORTS]-(:Evidence)
        RETURN count(f) AS v""",
}


def check() -> dict[str, int]:
    with GraphDatabase.driver(s.neo4j_uri, auth=(s.neo4j_user, s.neo4j_password)) as d:
        return {name: int(d.execute_query(q).records[0]["v"] or 0) for name, q in CHECKS.items()}


if __name__ == "__main__":
    result = check()
    print(json.dumps(result, indent=2))
    bad = {k: v for k, v in result.items() if v}
    print("\nCONSISTENT: no duplicates" if not bad else f"\nINCONSISTENT: {bad}")
    sys.exit(1 if bad else 0)
