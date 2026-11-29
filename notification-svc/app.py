"""Builds monthly teacher digests from student.risk_scored events."""
import logging
import os
import threading
import uuid
from datetime import datetime, timezone

import requests
from fastapi import FastAPI
from sqlalchemy.exc import IntegrityError

from common.db import Base, Digest, EngineHolder, ProcessedEvent, utcnow
from common.kafka import envelope, make_consumer

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("notification-svc")
THRESHOLD = float(os.getenv("RISK_DIGEST_THRESHOLD", "60"))
WEBHOOK = os.getenv("DIGEST_WEBHOOK", "")

app = FastAPI(title="notification-svc", version="1.0")


def consume_forever():
    consumer = make_consumer("notification-svc", ["student.risk_scored"])
    log.info("notification-svc consumer ready")
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            log.error("Kafka error: %s", msg.error())
            continue
        env = envelope(msg)
        data = env["data"]
        with EngineHolder.session() as db:
            try:
                db.add(ProcessedEvent(topic=msg.topic(), partition=msg.partition(),
                                      offset=msg.offset(), consumer="notification-svc"))
                db.flush()
            except IntegrityError:
                db.rollback()
                consumer.commit(msg)
                continue

            value = float(data.get("score", 0) or 0)
            if value >= THRESHOLD:
                tenant = str(env["tenant_id"] or "unknown")
                period = utcnow().strftime("%Y-%m")
                sid = str(data.get("studentId") or "")
                digest = db.query(Digest).filter_by(tenant_id=tenant, period=period).first()
                if digest is None:
                    digest = Digest(id=str(uuid.uuid4()), tenant_id=tenant, period=period,
                                    student_ids=[], details=[], message="", sent=False)
                    db.add(digest)
                if sid and sid not in digest.student_ids:
                    digest.student_ids.append(sid)
                    digest.details.append({
                        "student_id": sid, "score": value, "level": data.get("level"),
                        "factors": data.get("factors", {}),
                    })
                digest.message = (
                    f"{len(digest.student_ids)} students are sliding this month "
                    f"(risk >= {THRESHOLD:.0f}). Review them in the risk dashboard."
                )
                db.commit()
                log.info("digest %s now has %d students", period, len(digest.student_ids))
        consumer.commit(msg)


def send_digest(digest_id: str) -> bool:
    with EngineHolder.session() as db:
        digest = db.get(Digest, digest_id)
        if not digest:
            return False
        if WEBHOOK:
            try:
                requests.post(WEBHOOK, json={
                    "tenantId": digest.tenant_id, "period": digest.period,
                    "message": digest.message, "studentIds": digest.student_ids,
                }, timeout=10)
            except requests.RequestException as exc:
                log.warning("digest webhook failed: %s", exc)
                return False
        digest.sent = True
        db.commit()
    return True


@app.on_event("startup")
def startup():
    Base.metadata.create_all(EngineHolder.engine(), tables=[
        t for t in Base.metadata.sorted_tables if t.name in {"digests", "processed_events"}
    ])
    threading.Thread(target=consume_forever, daemon=True).start()


@app.get("/health")
def health():
    return {"service": "notification-svc", "threshold": THRESHOLD, "webhook": bool(WEBHOOK)}


@app.get("/digests")
def digests():
    with EngineHolder.session() as db:
        rows = db.query(Digest).order_by(Digest.created_at.desc()).limit(50).all()
        return [{
            "id": r.id, "tenant_id": r.tenant_id, "period": r.period,
            "count": len(r.student_ids), "message": r.message,
            "sent": r.sent, "created_at": r.created_at,
        } for r in rows]


@app.get("/digests/{digest_id}")
def digest_detail(digest_id: str):
    with EngineHolder.session() as db:
        row = db.get(Digest, digest_id)
        if not row:
            return {"error": "not found"}
        return {
            "id": row.id, "tenant_id": row.tenant_id, "period": row.period,
            "student_ids": row.student_ids, "details": row.details,
            "message": row.message, "sent": row.sent,
        }


@app.post("/digests/{digest_id}/send")
def send(digest_id: str):
    return {"sent": send_digest(digest_id)}
