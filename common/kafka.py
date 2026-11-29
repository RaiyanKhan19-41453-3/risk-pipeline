"""Thin Kafka helpers shared by all pipeline services."""
import json
import os

from confluent_kafka import Consumer, Producer

BROKERS = os.getenv("KAFKA_BROKERS", "kafka:9092")

TOPICS = [
    "attendance.recorded",
    "invoice.paid",
    "invoice.overdue",
    "result.published",
    "student.features_ready",
    "student.risk_scored",
]


def make_consumer(group_id: str, topics: list[str] | None = None) -> Consumer:
    consumer = Consumer(
        {
            "bootstrap.servers": BROKERS,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "session.timeout.ms": 10000,
            "max.poll.interval.ms": 300000,
        }
    )
    consumer.subscribe(topics or TOPICS)
    return consumer


def make_producer() -> Producer:
    return Producer(
        {
            "bootstrap.servers": BROKERS,
            "enable.idempotence": True,
            "acks": "all",
            "message.timeout.ms": 15000,
        }
    )


def publish(producer: Producer, topic: str, key: str, value: dict) -> None:
    producer.produce(topic, key=key, value=json.dumps(value, default=str).encode("utf-8"))
    producer.flush()


def envelope(msg) -> dict:
    """Decode a Kafka message envelope produced by the coaching platform."""
    try:
        data = json.loads(msg.value().decode("utf-8"))
    except Exception:
        return {}
    if "payload" in data and isinstance(data["payload"], dict):
        payload = data["payload"]
    else:
        payload = data
    return {
        "event_id": data.get("eventId"),
        "event_type": data.get("eventType"),
        "tenant_id": data.get("tenantId"),
        "occurred_at": data.get("occurredAt"),
        "data": payload,
    }


def field(data: dict, *names: str, default=None):
    """Case-insensitive key lookup — .NET anonymous types emit PascalCase."""
    lowered = {str(k).lower(): v for k, v in data.items()}
    for name in names:
        if name.lower() in lowered:
            return lowered[name.lower()]
    return default
