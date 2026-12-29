"""Kafka helpers shared by all services.

Delivery semantics used throughout the pipeline:
  * producers: acks=all + enable.idempotence -> no duplicates caused by producer retries
  * consumers: auto-commit disabled, offset committed only AFTER the message is fully processed
    -> at-least-once delivery; duplicates are neutralized by idempotent processing downstream
"""
import json
import logging
import os
import signal
import socket
from typing import Callable

from confluent_kafka import Consumer, KafkaError, Message, Producer
from pydantic import BaseModel

from .config import settings
from .observability import maybe_crash

log = logging.getLogger(__name__)


def make_producer() -> Producer:
    return Producer({
        "bootstrap.servers": settings.kafka_bootstrap,
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 5,
    })


def make_consumer(group_id: str, topics: list[str]) -> Consumer:
    consumer = Consumer({
        "bootstrap.servers": settings.kafka_bootstrap,
        "group.id": group_id,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        # LLM calls can be slow; give the consumer enough time before it is considered dead
        "max.poll.interval.ms": 600_000,
        # Static membership: a restarted container (same hostname) rejoins as the same member and
        # gets its partitions back immediately, without a full rebalance of the group.
        "group.instance.id": f"{group_id}-{os.environ.get('HOSTNAME') or socket.gethostname()}",
        # A member that does not come back is dropped after 10 s and its partitions are reassigned.
        "session.timeout.ms": 10_000,
        "heartbeat.interval.ms": 3_000,
    })
    consumer.subscribe(topics)
    return consumer


def produce_model(producer: Producer, topic: str, key: str, value: BaseModel) -> None:
    producer.produce(topic, key=key.encode(), value=value.model_dump_json().encode())
    producer.poll(0)  # serve delivery callbacks


def decode(msg: Message) -> dict:
    return json.loads(msg.value())


def run_consumer(consumer: Consumer, handle: Callable[[Message], None], producer: Producer | None = None,
                 stage: str = "consumer") -> None:
    """Poll loop: handle one message, flush outputs, then commit its offset.

    If the process dies between handle() and commit(), the message is delivered again
    (at-least-once). That is intended and is exactly what the duplicate experiment exercises.
    """
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    try:
        while running:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    log.error("Kafka error: %s", msg.error())
                continue
            handle(msg)
            if producer is not None:
                producer.flush()  # outputs must be durable before we commit the input
            maybe_crash(stage)    # failure injection: the worst moment, outputs written but not committed
            consumer.commit(message=msg, asynchronous=False)
    finally:
        consumer.close()
