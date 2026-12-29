"""Shows the state of the pipeline: consumer lag per stage, DLQ size, cache size, graph size, metrics.

Usage:  .venv/bin/python tools/status.py            (once)
        .venv/bin/python tools/status.py --watch    (refresh every 2 s)

collect() returns the same data as a dict; the experiment scripts use it.
"""
import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import redis  # noqa: E402
from confluent_kafka import Consumer, TopicPartition  # noqa: E402
from neo4j import GraphDatabase  # noqa: E402

from pipeline.config import settings as s  # noqa: E402
from pipeline.observability import read_metrics  # noqa: E402

STAGES = [(s.group_extractor, s.topic_chunks), (s.group_validator, s.topic_raw_facts),
          (s.group_writer, s.topic_valid_facts)]


def topic_size(c: Consumer, topic: str) -> tuple[list[TopicPartition], int]:
    parts = [TopicPartition(topic, p) for p in c.list_topics(topic, timeout=5).topics[topic].partitions]
    return parts, sum(c.get_watermark_offsets(tp, timeout=5)[1] for tp in parts)


def lag(group: str, topic: str) -> tuple[int, int]:
    c = Consumer({"bootstrap.servers": s.kafka_bootstrap, "group.id": group, "enable.auto.commit": False})
    try:
        parts, end = topic_size(c, topic)
        committed = sum(max(tp.offset, 0) for tp in c.committed(parts, timeout=5))
        return end, end - committed
    finally:
        c.close()


def graph_counts() -> dict:
    with GraphDatabase.driver(s.neo4j_uri, auth=(s.neo4j_user, s.neo4j_password)) as d:
        rec = d.execute_query("""
            CALL () { MATCH (n:Entity) RETURN count(n) AS entities }
            CALL () { MATCH (n:Fact) RETURN count(n) AS facts }
            CALL () { MATCH (n:Evidence) RETURN count(n) AS evidence }
            CALL () { MATCH (n:Report) RETURN count(n) AS reports }
            RETURN entities, facts, evidence, reports""").records[0]
    return dict(rec)


def collect() -> dict:
    data: dict = {"stages": {}}
    for group, topic in STAGES:
        total, behind = lag(group, topic)
        data["stages"][topic] = {"messages": total, "group": group, "lag": behind}
    c = Consumer({"bootstrap.servers": s.kafka_bootstrap, "group.id": "status-tool"})
    data["dlq"] = topic_size(c, s.topic_dlq)[1]
    c.close()
    r = redis.Redis.from_url(s.redis_url)
    data["cache"] = sum(1 for _ in r.scan_iter("llm:*", count=1000))
    data["graph"] = graph_counts()
    data["metrics"] = read_metrics()
    return data


def render(d: dict) -> str:
    lines = [f"{t:<12} messages={v['messages']:<6} {v['group']:<10} lag={v['lag']}" for t, v in d["stages"].items()]
    lines.append(f"{'dlq':<12} messages={d['dlq']}")
    lines.append(f"cache        stored LLM outputs={d['cache']}")
    g = d["graph"]
    lines.append(f"neo4j        entities={g['entities']} facts={g['facts']} evidence={g['evidence']} reports={g['reports']}")
    if d["metrics"]:
        m = {k: (int(v) if float(v).is_integer() else round(v)) for k, v in sorted(d["metrics"].items())}
        lines.append("metrics      " + "  ".join(f"{k}={v}" for k, v in m.items()))
    return "\n".join(lines)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--watch", action="store_true")
    args = ap.parse_args()
    while True:
        out = render(collect())
        if args.watch:
            print("\033[2J\033[H" + time.strftime("%H:%M:%S") + "\n" + out, flush=True)
            time.sleep(2)
        else:
            print(out)
            break
