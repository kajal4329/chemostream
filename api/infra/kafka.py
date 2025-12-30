import json
from confluent_kafka import Producer
from api.core.config import settings

_producer = None

def get_producer() -> Producer:
    global _producer
    if _producer is None:
        _producer = Producer({"bootstrap.servers": settings.kafka_brokers})
    return _producer

def publish(topic: str, key: str, value: dict) -> None:
    p = get_producer()
    p.produce(topic, key=key, value=json.dumps(value).encode("utf-8"))
    p.flush(5)
