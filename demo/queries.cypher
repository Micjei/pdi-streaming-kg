// Queries for the live demo (paste into Neo4j Browser, http://localhost:7474).

// 1) Facts of one report with their provenance (table view)
MATCH (r:Report)<-[:PART_OF]-(c:Chunk)<-[:FROM]-(ev:Evidence)-[:SUPPORTS]->(f:Fact),
      (s:Entity)<-[:SUBJECT]-(f)-[:OBJECT]->(o:Entity)
WHERE r.url CONTAINS 'aa21-243a'
RETURN s.name AS subject, f.predicate AS predicate, o.name AS object,
       ev.quote AS evidence, ev.model AS model, ev.rules_version AS rules, c.id AS chunk
ORDER BY chunk;

// 2) The same as a graph: report -> chunk -> evidence -> fact -> entities
MATCH p = (r:Report)<-[:PART_OF]-(:Chunk)<-[:FROM]-(:Evidence)-[:SUPPORTS]->(:Fact)-[:SUBJECT|OBJECT]->(:Entity)
WHERE r.url CONTAINS 'aa21-243a'
RETURN p;

// 3) Direct knowledge-graph edges around one entity
MATCH p = (e:Entity {name: 'MedusaLocker'})-[:USES|TARGETS|EXPLOITS|ATTRIBUTED_TO]->(:Entity)
RETURN p;

// 4) Counts for the kill demo: run before and after the kill, the numbers must not grow
MATCH (r:Report)<-[:PART_OF]-(:Chunk)<-[:FROM]-(ev:Evidence)-[:SUPPORTS]->(f:Fact)
WHERE r.url CONTAINS 'aa22-181a'
RETURN count(DISTINCT f) AS facts, count(DISTINCT ev) AS evidence, count(ev) AS evidence_paths;

// 5) Duplicate check: every value must be 0 (same checks as tools/check_consistency.py)
MATCH (s:Entity)<-[:SUBJECT]-(f:Fact)-[:OBJECT]->(o:Entity)
WITH s.id AS s, f.predicate AS p, o.id AS o, count(f) AS n WHERE n > 1
RETURN 'duplicate_facts' AS check, coalesce(sum(n - 1), 0) AS extra;
