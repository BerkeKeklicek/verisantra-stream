"""Thin wrapper around confluent-kafka for JSON records."""

from __future__ import annotations

import json
import time
from typing import Callable, Iterable

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient

from vs_producer.config import KAFKA_BOOTSTRAP


def wait_for_kafka(bootstrap: str = KAFKA_BOOTSTRAP, attempts: int = 60) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    for _ in range(attempts):
        try:
            admin.list_topics(timeout=5)
            return
        except Exception:  # noqa: BLE001 - broker not up yet
            time.sleep(2)
    raise RuntimeError(f"Kafka not reachable at {bootstrap}")


def make_producer(bootstrap: str = KAFKA_BOOTSTRAP) -> Producer:
    return Producer(
        {
            "bootstrap.servers": bootstrap,
            "linger.ms": 50,
            "compression.type": "zstd",
            "enable.idempotence": True,
        }
    )


def send_all(producer: Producer, topic: str, records: Iterable[dict], key: Callable[[dict], str]) -> int:
    n = 0
    for rec in records:
        while True:
            try:
                producer.produce(topic, key=key(rec), value=json.dumps(rec, ensure_ascii=False))
                break
            except BufferError:
                producer.poll(0.5)  # local queue full: let it drain
        n += 1
        if n % 5000 == 0:
            producer.poll(0)
    producer.flush()
    return n
