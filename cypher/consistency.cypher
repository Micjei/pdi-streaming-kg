// Consistency checks used by the experiments. Each query should return 0 in a healthy graph.

// 1) Entities with the same normalized name and type (alias resolution failed)
MATCH (e:Entity)
WITH toLower(trim(e.name)) AS name, e.type AS type, count(*) AS n
WHERE n > 1
RETURN 'duplicate_entities' AS check, count(*) AS violations;

// 2) Facts with the same subject, predicate and object stored as different nodes
MATCH (f:Fact)-[:SUBJECT]->(s:Entity), (f)-[:OBJECT]->(o:Entity)
WITH s.id AS s, f.predicate AS p, o.id AS o, count(f) AS n
WHERE n > 1
RETURN 'duplicate_facts' AS check, count(*) AS violations;

// 3) Facts without any supporting evidence (provenance missing)
MATCH (f:Fact)
WHERE NOT (f)<-[:SUPPORTS]-(:Evidence)
RETURN 'facts_without_evidence' AS check, count(f) AS violations;

// 4) Duplicate relationships between the same pair of nodes
MATCH (a)-[r]->(b)
WITH a, b, type(r) AS t, count(r) AS n
WHERE n > 1
RETURN 'duplicate_relationships' AS check, count(*) AS violations;
