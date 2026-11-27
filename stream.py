"""Shared JSON transport. Each flush checks delivery acknowledgements."""
import json
import os
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import KafkaException, KafkaError


def settings():
    path = Path(os.getenv("KAFKA_CONFIG", "config/local.properties"))
    values = {}
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        if line.strip() and not line.lstrip().startswith(("#", "!")):
            key, value = line.split("=", 1)
            values[key.strip()] = value.strip()
    return values


class Publisher:
    def __init__(self):
        self.client = Producer({**settings(), "enable.idempotence": True, "delivery.timeout.ms": 60000})
        self.errors = []

    def delivered(self, err, message):
        if err:
            self.errors.append(str(err))

    def send(self, topic, key, value):
        payload = json.dumps(value, allow_nan=False, separators=(",", ":")).encode()
        while True:
            self.client.poll(0)
            if self.errors:
                raise RuntimeError(self.errors[0])
            try:
                self.client.produce(topic, key=key, value=payload, on_delivery=self.delivered)
                return
            except BufferError:
                self.client.poll(0.1)

    def flush(self):
        if self.client.flush(65) or self.errors:
            raise RuntimeError(self.errors or "Kafka delivery timed out")


def create_topics():
    client = AdminClient(settings())
    futures = client.create_topics([NewTopic(name, num_partitions=3, replication_factor=-1)
                                    for name in ("taxi_trips", "trip_summary")])
    for name, future in futures.items():
        try:
            future.result()
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
        print(name, "ready")


if __name__ == "__main__":
    create_topics()
