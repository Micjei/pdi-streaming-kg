"""Checks that every component of the stack is reachable and initialized.

Run from the project root:  .venv/bin/python tools/smoke_test.py   (or: make smoke)
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import httpx  # noqa: E402
import redis  # noqa: E402
from confluent_kafka.admin import AdminClient  # noqa: E402
from neo4j import GraphDatabase  # noqa: E402

from pipeline.config import settings  # noqa: E402

EXPECTED_TOPICS = {settings.topic_chunks, settings.topic_raw_facts, settings.topic_valid_facts, settings.topic_dlq}
ok = True


def report(name: str, passed: bool, detail: str = "", required: bool = True) -> None:
    global ok
    mark = "OK  " if passed else ("FAIL" if required else "WARN")
    print(f"[{mark}] {name:<10} {detail}")
    if required and not passed:
        ok = False


# Kafka
try:
    md = AdminClient({"bootstrap.servers": settings.kafka_bootstrap}).list_topics(timeout=5)
    topics = set(md.topics)
    missing = EXPECTED_TOPICS - topics
    parts = {t: len(md.topics[t].partitions) for t in EXPECTED_TOPICS & topics}
    report("Kafka", not missing, f"topics={parts}" + (f" missing={sorted(missing)} -> run `make init`" if missing else ""))
except Exception as e:
    report("Kafka", False, str(e))

# Neo4j
try:
    with GraphDatabase.driver(settings.neo4j_uri, auth=(settings.neo4j_user, settings.neo4j_password)) as drv:
        drv.verify_connectivity()
        records, _, _ = drv.execute_query("SHOW CONSTRAINTS YIELD name RETURN collect(name) AS names")
        names = records[0]["names"]
        report("Neo4j", len(names) >= 5, f"constraints={len(names)}" + ("" if len(names) >= 5 else " -> run `make init`"))
except Exception as e:
    report("Neo4j", False, str(e))

# Redis
try:
    report("Redis", redis.Redis.from_url(settings.redis_url).ping())
except Exception as e:
    report("Redis", False, str(e))

# LLM (optional in step 1)
try:
    tags = httpx.get(f"{settings.llm_base_url}/api/tags", timeout=5).json()
    models = [m["name"] for m in tags.get("models", [])]
    has_model = any(m.startswith(settings.llm_model) for m in models)
    report("Ollama", has_model, f"models={models}" + ("" if has_model else f" -> run `ollama pull {settings.llm_model}`"), required=False)
except Exception as e:
    report("Ollama", False, f"not reachable ({e.__class__.__name__}) -> start the Ollama app", required=False)

print("\nAll required components OK." if ok else "\nSome required components FAILED.")
sys.exit(0 if ok else 1)
