"""Summarizes the dead-letter queue: rejection reasons, counted both as messages and as distinct rejections.

The DLQ is an append-only Kafka topic, so a validator that crashes after publishing rejections but
before committing its offset publishes them again (at-least-once). The graph is protected by MERGE,
the DLQ is not. Rejection statistics must therefore count DISTINCT rejections: the same fact from the
same chunk, rejected by the same rules for the same reason, counts once.

Usage:  .venv/bin/python tools/dlq_summary.py [--examples 3]
"""
import argparse
import json
import sys
import uuid
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition  # noqa: E402

from pipeline.config import settings as s  # noqa: E402


def read_dlq() -> list[dict]:
    c = Consumer({"bootstrap.servers": s.kafka_bootstrap, "group.id": f"dlq-summary-{uuid.uuid4().hex}",
                  "enable.auto.commit": False})
    try:
        parts = list(c.list_topics(s.topic_dlq, timeout=5).topics[s.topic_dlq].partitions)
        ends = {p: c.get_watermark_offsets(TopicPartition(s.topic_dlq, p), timeout=5)[1] for p in parts}
        todo = sum(ends.values())
        c.assign([TopicPartition(s.topic_dlq, p, OFFSET_BEGINNING) for p in parts])
        out: list[dict] = []
        while len(out) < todo:
            msgs = c.consume(num_messages=500, timeout=2.0)
            if not msgs:
                break
            out.extend(json.loads(m.value()) for m in msgs if not m.error())
        return out
    finally:
        c.close()


def dedup_key(d: dict) -> tuple:
    return (d["chunk_id"], d["model"], d["prompt_version"], d.get("rules_version"), d["reason"],
            json.dumps(d["fact"], sort_keys=True))


def summarize(records: list[dict] | None = None) -> dict:
    records = read_dlq() if records is None else records
    messages, distinct, seen = Counter(), Counter(), set()
    for d in records:
        messages[d["reason"]] += 1
        k = dedup_key(d)
        if k not in seen:
            seen.add(k)
            distinct[d["reason"]] += 1
    return {"messages": len(records), "distinct": len(seen),
            "by_reason": {r: {"messages": messages[r], "distinct": distinct[r]} for r, _ in distinct.most_common()}}


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--examples", type=int, default=0, help="show N example details per reason")
    args = ap.parse_args()
    records = read_dlq()
    summary = summarize(records)
    print(f"DLQ: {summary['messages']} messages, {summary['distinct']} distinct rejections\n")
    print(f"{'reason':<26}{'distinct':>9}{'messages':>10}")
    for reason, v in summary["by_reason"].items():
        print(f"{reason:<26}{v['distinct']:>9}{v['messages']:>10}")
    if args.examples:
        examples = defaultdict(list)
        for d in records:
            if len(examples[d["reason"]]) < args.examples and d["detail"] not in examples[d["reason"]]:
                examples[d["reason"]].append(d["detail"])
        for reason, details in examples.items():
            print(f"\n{reason}:")
            for det in details:
                print(f"  - {det[:120]}")
