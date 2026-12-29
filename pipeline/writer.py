"""Writer: consumes valid facts and writes them to Neo4j with idempotent MERGE.

Messages are processed in batches: one Neo4j transaction per batch, and the Kafka offsets are
committed only after that transaction succeeded. A crash in between means the batch is written
again, which is harmless because every node is MERGEd on a deterministic id.

Graph model:
  (:Report)<-[:PART_OF]-(:Chunk)<-[:FROM]-(:Evidence)-[:SUPPORTS]->(:Fact)
  (:Fact)-[:SUBJECT]->(:Entity), (:Fact)-[:OBJECT]->(:Entity)
  plus a direct (:Entity)-[:USES|EXPLOITS|TARGETS|ATTRIBUTED_TO]->(:Entity) edge for easy browsing.
"""
import signal
import time
import uuid

from confluent_kafka import KafkaError
from neo4j import GraphDatabase

from .config import settings
from .kafka_utils import decode, make_consumer
from .observability import incr, maybe_crash, setup_logging
from .schemas import ValidFact

log = setup_logging("writer")

MERGE_FACTS = """
UNWIND $facts AS f
MERGE (r:Report {id: f.report_id})
  ON CREATE SET r.url = f.source_url, r.title = f.report_title
MERGE (c:Chunk {id: f.chunk_id})
MERGE (c)-[:PART_OF]->(r)
MERGE (s:Entity {id: f.subject_id})
  ON CREATE SET s.name = f.subject_name, s.type = f.subject_type, s.attack_id = f.subject_attack_id
MERGE (o:Entity {id: f.object_id})
  ON CREATE SET o.name = f.object_name, o.type = f.object_type, o.attack_id = f.object_attack_id
MERGE (fact:Fact {id: f.fact_id})
  ON CREATE SET fact.predicate = f.predicate
MERGE (fact)-[:SUBJECT]->(s)
MERGE (fact)-[:OBJECT]->(o)
MERGE (ev:Evidence {id: f.evidence_id})
  ON CREATE SET ev.quote = f.quote, ev.confidence = f.confidence, ev.model = f.model,
                ev.prompt_version = f.prompt_version, ev.rules_version = f.rules_version
MERGE (ev)-[:SUPPORTS]->(fact)
MERGE (ev)-[:FROM]->(c)
"""

# Relationship types cannot be parameters in Cypher, so one query per predicate (constants, not user input).
MERGE_DIRECT_EDGE = """
UNWIND [f IN $facts WHERE f.predicate = '{p}'] AS f
MATCH (s:Entity {{id: f.subject_id}}), (o:Entity {{id: f.object_id}})
MERGE (s)-[:{p}]->(o)
"""
PREDICATES = ["USES", "EXPLOITS", "TARGETS", "ATTRIBUTED_TO"]

# ---- Non-idempotent variant, used only as the baseline of the duplicate experiment ----
# (IDEMPOTENT_WRITES=0). Facts and evidence get random ids and are CREATEd, so every redelivered
# message adds new nodes and edges. Entities, reports and chunks are still MERGEd by id, so the
# duplicates measured are exactly the ones caused by reprocessing facts.
CREATE_FACTS = """
UNWIND $facts AS f
MERGE (r:Report {id: f.report_id})
  ON CREATE SET r.url = f.source_url, r.title = f.report_title
MERGE (c:Chunk {id: f.chunk_id})
MERGE (c)-[:PART_OF]->(r)
MERGE (s:Entity {id: f.subject_id})
  ON CREATE SET s.name = f.subject_name, s.type = f.subject_type, s.attack_id = f.subject_attack_id
MERGE (o:Entity {id: f.object_id})
  ON CREATE SET o.name = f.object_name, o.type = f.object_type, o.attack_id = f.object_attack_id
CREATE (fact:Fact {id: f.fact_id, predicate: f.predicate})
CREATE (fact)-[:SUBJECT]->(s)
CREATE (fact)-[:OBJECT]->(o)
CREATE (ev:Evidence {id: f.evidence_id, quote: f.quote, confidence: f.confidence, model: f.model,
                     prompt_version: f.prompt_version, rules_version: f.rules_version})
CREATE (ev)-[:SUPPORTS]->(fact)
CREATE (ev)-[:FROM]->(c)
"""
CREATE_DIRECT_EDGE = MERGE_DIRECT_EDGE.replace("MERGE (s)-", "CREATE (s)-")


def write_batch(tx, facts: list[dict]) -> None:
    if settings.idempotent_writes:
        tx.run(MERGE_FACTS, facts=facts).consume()
        edge_query = MERGE_DIRECT_EDGE
    else:
        for f in facts:   # throw the deterministic ids away
            f["fact_id"], f["evidence_id"] = uuid.uuid4().hex, uuid.uuid4().hex
        tx.run(CREATE_FACTS, facts=facts).consume()
        edge_query = CREATE_DIRECT_EDGE
    for p in PREDICATES:
        tx.run(edge_query.format(p=p), facts=facts).consume()


def main() -> None:
    driver = GraphDatabase.driver(settings.neo4j_uri, auth=(settings.neo4j_user, settings.neo4j_password))
    driver.verify_connectivity()
    consumer = make_consumer(settings.group_writer, [settings.topic_valid_facts])
    written = 0
    running = True
    log.info("idempotent_writes=%s batch_size=%d", settings.idempotent_writes, settings.writer_batch_size)

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    try:
        while running:
            msgs = consumer.consume(num_messages=settings.writer_batch_size, timeout=1.0)
            facts = []
            for m in msgs:
                if m.error():
                    if m.error().code() != KafkaError._PARTITION_EOF:
                        log.error("Kafka error: %s", m.error())
                    continue
                facts.append(ValidFact.model_validate(decode(m)).model_dump())
            if not facts:
                continue

            start = time.perf_counter()
            with driver.session() as session:
                session.execute_write(write_batch, facts)   # retried automatically on transient errors
            incr("writer_batches")
            incr("facts_written", len(facts))
            maybe_crash("writer")                            # failure injection: written, not committed
            consumer.commit(asynchronous=False)              # only after the transaction succeeded
            written += len(facts)
            log.info("batch=%d in %.0f ms, total written=%d", len(facts), (time.perf_counter() - start) * 1000, written)
    finally:
        consumer.close()
        driver.close()


if __name__ == "__main__":
    main()
