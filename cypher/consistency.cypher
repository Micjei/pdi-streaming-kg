// Consistency checks for manual use (make consistency). Each query counts EXTRA copies,
// so every query returns 0 in a healthy graph. tools/check_consistency.py runs the same checks.

// 1) Entities with the same type and normalized name (alias resolution failed)
MATCH (e:Entity)
WITH e.type AS t, coalesce(e.attack_id, toLower(trim(e.name))) AS key, count(*) AS n WHERE n > 1
RETURN 'duplicate_entities' AS check, sum(n - 1) AS extra;

// 2) Same (subject, predicate, object) stored as more than one Fact node
MATCH (s:Entity)<-[:SUBJECT]-(f:Fact)-[:OBJECT]->(o:Entity)
WITH s.id AS s, f.predicate AS p, o.id AS o, count(f) AS n WHERE n > 1
RETURN 'duplicate_facts' AS check, sum(n - 1) AS extra;

// 3) Same fact + chunk + quote stored more than once (a reprocessed message)
MATCH (c:Chunk)<-[:FROM]-(ev:Evidence)-[:SUPPORTS]->(f:Fact),
      (s:Entity)<-[:SUBJECT]-(f)-[:OBJECT]->(o:Entity)
WITH s.id AS s, f.predicate AS p, o.id AS o, c.id AS c, ev.quote AS q, count(ev) AS n WHERE n > 1
RETURN 'duplicate_evidence' AS check, sum(n - 1) AS extra;

// 4) Same direct edge between two entities stored more than once
MATCH (a:Entity)-[r]->(b:Entity)
WITH a, b, type(r) AS t, count(r) AS n WHERE n > 1
RETURN 'duplicate_edges' AS check, sum(n - 1) AS extra;

// 5) Facts without any supporting evidence (provenance missing)
MATCH (f:Fact) WHERE NOT (f)<-[:SUPPORTS]-(:Evidence)
RETURN 'facts_without_evidence' AS check, count(f) AS extra;
