"""Kafka helpers with strict validation, dead-lettering and an atomic outbox relay."""
import json
import logging
import os
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Consumer, Producer
from sqlalchemy.exc import IntegrityError

from common.db import EngineHolder, OutboxEvent, utcnow

log = logging.getLogger("kafka")
BROKERS = os.getenv("KAFKA_BROKERS", "kafka:9092")
DLQ_TOPIC = "pipeline.dlq"
MAX_MESSAGE_BYTES = 128 * 1024
TOPICS = [
    "attendance.recorded", "invoice.paid", "invoice.overdue", "result.published",
    "student.features_ready", "student.risk_scored", DLQ_TOPIC,
]


def make_consumer(group_id: str, topics: list[str] | None = None) -> Consumer:
    consumer = Consumer({
        "bootstrap.servers": BROKERS,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "session.timeout.ms": 10000,
        "max.poll.interval.ms": 300000,
        "message.max.bytes": MAX_MESSAGE_BYTES,
    })
    consumer.subscribe(topics or TOPICS)
    return consumer


def make_producer() -> Producer:
    return Producer({
        "bootstrap.servers": BROKERS,
        "enable.idempotence": True,
        "acks": "all",
        "message.timeout.ms": 15000,
        "delivery.timeout.ms": 30000,
    })


def publish(producer: Producer, topic: str, key: str, value: dict) -> bool:
    """Publish with strict JSON and an explicit delivery report — no silent losses."""
    try:
        payload = json.dumps(value, default=str, allow_nan=False,
                             separators=(",", ":")).encode("utf-8")
    except (ValueError, TypeError) as exc:
        log.error("refusing to publish non-serialisable event to %s: %s", topic, exc)
        return False
    if len(payload) > MAX_MESSAGE_BYTES:
        log.error("event too large for %s (%d bytes)", topic, len(payload))
        return False
    delivered = {"error": None}

    def callback(err, message):
        delivered["error"] = err
        _delivery_report(topic, err)

    try:
        producer.produce(topic, key=key, value=payload, callback=callback)
        remaining = producer.flush(10)
        if delivered["error"] is not None or remaining:
            return False
        return True
    except Exception as exc:
        log.error("publish to %s failed: %s", topic, exc)
        return False


def _delivery_report(topic: str, error) -> None:
    if error is not None:
        log.error("delivery failed for %s: %s", topic, error)


def envelope(msg) -> dict:
    """Decode and validate an event envelope. Returns {} for anything malformed."""
    try:
        raw = msg.value()
        if not raw or len(raw) > MAX_MESSAGE_BYTES:
            return {}
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError, TypeError):
        return {}
    if not isinstance(data, dict):
        return {}
    body = data.get("payload", data)
    if not isinstance(body, dict):
        return {}
    return {
        "event_id": safe_id(data.get("eventId")),
        "event_type": str(data.get("eventType") or ""),
        "tenant_id": safe_id(data.get("tenantId")),
        "occurred_at": data.get("occurredAt"),
        "data": body,
    }


def field(data: dict, *names: str, default=None):
    if not isinstance(data, dict):
        return default
    lowered = {str(k).lower(): v for k, v in data.items()}
    for name in names:
        if name.lower() in lowered:
            return lowered[name.lower()]
    return default


def safe_float(value, default=0.0, low=None, high=None):
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return float(default)
    if number != number or number in (float("inf"), float("-inf")):
        return float(default)
    if low is not None:
        number = max(low, number)
    if high is not None:
        number = min(high, number)
    return number


def safe_list(value):
    return list(value) if isinstance(value, (list, tuple)) else []


def safe_id(value, maximum: int = 64) -> str:
    if value is None or isinstance(value, (dict, list)):
        return ""
    return str(value)[:maximum]


def parse_ts(value, fallback=None):
    """Always return a timezone-aware UTC datetime."""
    fallback = fallback or utcnow()
    if not isinstance(value, str):
        return fallback
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    except ValueError:
        return fallback


def dead_letter(producer: Producer, msg, consumer_name: str, error: Exception) -> None:
    try:
        raw = msg.value().decode("utf-8", errors="replace")
    except Exception:
        raw = ""
    publish(producer, DLQ_TOPIC, safe_id(msg.key()), {
        "consumer": consumer_name,
        "topic": msg.topic(),
        "partition": msg.partition(),
        "offset": msg.offset(),
        "error": str(error)[:500],
        "raw": raw[:MAX_MESSAGE_BYTES],
        "at": utcnow().isoformat(),
    })


def mark_processed(msg, consumer_name: str, event_id: str = "") -> bool:
    """Business-level idempotency. Kafka offsets are broker-local and are reused when a
    dev broker is recreated, so they are NOT a safe dedupe key across broker restarts."""
    from common.db import ProcessedEventId

    cluster = os.getenv("KAFKA_CLUSTER_ID", "dev")
    key = event_id or f"{cluster}:{msg.topic()}:{msg.partition()}:{msg.offset()}"
    with EngineHolder.session() as db:
        try:
            db.add(ProcessedEventId(consumer=consumer_name, event_id=key[:120]))
            db.commit()
            return True
        except IntegrityError:
            db.rollback()
            return False


def relay_outbox_once(producer: Producer, limit: int = 200) -> int:
    """Publish committed outbox rows. Kept separate from the consuming transaction."""
    sent = 0
    with EngineHolder.session() as db:
        rows = db.query(OutboxEvent).filter(OutboxEvent.published_at.is_(None)) \
            .order_by(OutboxEvent.created_at).limit(limit).all()
        for row in rows:
            if publish(producer, row.topic, row.key, row.payload):
                row.published_at = utcnow()
                sent += 1
            else:
                row.attempts += 1
        if sent or any(row.attempts > 0 for row in rows):
            db.commit()
    return sent


def relay_outbox_forever(stop_event=None):
    producer = make_producer()
    while stop_event is None or not stop_event.is_set():
        try:
            relay_outbox_once(producer)
        except Exception as exc:
            log.error("outbox relay error: %s", exc)
        time.sleep(0.5)


def enqueue(db, topic: str, key: str, payload: dict) -> None:
    # JSON columns require plain JSON types — normalise datetimes/decimals first.
    normalised = json.loads(json.dumps(payload, default=str, allow_nan=False))
    db.add(OutboxEvent(id=str(uuid.uuid4()), topic=topic, key=key, payload=normalised))
