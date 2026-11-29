"""Builds monthly teacher digests from student.risk_scored events."""
import hashlib
import hmac
import logging
import os
import threading
import time
import uuid
from datetime import timezone

import requests
from fastapi import Depends, FastAPI, HTTPException, Query
from pydantic import FiniteFloat

from common.auth import verify_key
from common.db import Base, Digest, EngineHolder, migrate, utcnow
from common.kafka import (
    dead_letter, envelope, make_consumer, make_producer, mark_processed, parse_ts, safe_float, safe_id,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("notification-svc")
CONSUMER = "notification-svc"
THRESHOLD = safe_float(os.getenv("RISK_DIGEST_THRESHOLD", "60"), low=0, high=100)
WEBHOOK = os.getenv("DIGEST_WEBHOOK", "")
WEBHOOK_KEY = os.getenv("DIGEST_WEBHOOK_KEY", "")
HEARTBEAT = {"at": time.time(), "ok": True}

app = FastAPI(title="notification-svc", version="1.0")


def process(msg, consumer, producer) -> None:
    env = envelope(msg)
    data = env.get("data") or {}
    student_key = f"{env.get('event_id', '')}:{safe_id(data.get('studentId') or (msg.key().decode() if msg.key() else None))}"
    if not mark_processed(msg, CONSUMER, student_key):
        consumer.commit(msg)
        return
    sid = safe_id(data.get("studentId") or (msg.key().decode() if msg.key() else None))
    tenant = env["tenant_id"] or safe_id(data.get("tenantId"))
    score = safe_float(data.get("score"), low=0, high=100)
    if not sid or not tenant:
        raise ValueError("missing student or tenant id")
    if score < THRESHOLD:
        consumer.commit(msg)
        HEARTBEAT.update(at=time.time(), ok=True)
        return

    occurred = parse_ts(env["occurred_at"]).astimezone(timezone.utc)
    period = occurred.strftime("%Y-%m")
    level = str(data.get("level") or "unknown")[:20]
    with EngineHolder.session() as db:
        digest = db.query(Digest).filter_by(tenant_id=tenant, period=period).first()
        if digest is None:
            digest = Digest(id=str(uuid.uuid4()), tenant_id=tenant, period=period,
                            student_ids=[], details=[], message="", sent=False)
            db.add(digest)
        previous = next((d for d in digest.details if d.get("student_id") == sid), None)
        details = [d for d in digest.details if d.get("student_id") != sid]
        if previous is None or score > float(previous.get("score", 0)):
            details.append({"student_id": sid, "score": score, "level": level,
                            "factors": data.get("factors") if isinstance(data.get("factors"), dict) else {}})
        else:
            details.append(previous)
        digest.details = sorted(details, key=lambda d: -d["score"])[:200]
        digest.student_ids = [d["student_id"] for d in digest.details]
        digest.message = (f"{len(digest.student_ids)} students are sliding in {period} "
                          f"(risk >= {THRESHOLD:g}). Review them in the risk dashboard.")
        db.commit()
    consumer.commit(msg)
    HEARTBEAT.update(at=time.time(), ok=True)
    log.info("digest %s updated for %s", period, sid)


def consume_forever():
    consumer = make_consumer(CONSUMER, ["student.risk_scored"])
    producer = make_producer()
    log.info("notification-svc consumer ready")
    while True:
        HEARTBEAT["at"] = time.time()
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            log.error("Kafka error: %s", msg.error())
            continue
        try:
            process(msg, consumer, producer)
        except Exception as exc:
            log.exception("failed to build digest")
            try:
                dead_letter(producer, msg, CONSUMER, exc)
            except Exception:
                log.exception("dead-letter failed")
            consumer.commit(msg)


def send_digest(digest_id: str) -> str:
    with EngineHolder.session() as db:
        digest = db.get(Digest, digest_id)
        if not digest:
            return "not_found"
        if digest.sent:
            return "already_sent"
        body = {"tenantId": digest.tenant_id, "period": digest.period,
                "message": digest.message, "studentIds": digest.student_ids,
                "details": digest.details}
        raw = requests.utils.json_dumps(body) if hasattr(requests.utils, "json_dumps") else __import__("json").dumps(body)
        headers = {"Content-Type": "application/json"}
        if WEBHOOK and WEBHOOK_KEY:
            headers["X-Digest-Signature"] = hmac.new(WEBHOOK_KEY.encode(), raw.encode(), hashlib.sha256).hexdigest()
        if WEBHOOK:
            try:
                response = requests.post(WEBHOOK, data=raw.encode(), headers=headers, timeout=10)
                if not response.ok:
                    return "delivery_failed"
            except requests.RequestException as exc:
                log.warning("digest webhook failed: %s", exc)
                return "delivery_failed"
        digest.sent = True
        db.commit()
    return "sent"


@app.on_event("startup")
def startup():
    migrate()
    Base.metadata.create_all(EngineHolder.engine(), tables=[
        t for t in Base.metadata.sorted_tables
        if t.name in {"digests", "processed_events", "processed_event_ids"}
    ])
    threading.Thread(target=consume_forever, daemon=True).start()


@app.get("/health")
def health():
    fresh = time.time() - HEARTBEAT["at"] < 90
    try:
        with EngineHolder.session() as db:
            db.execute(__import__("sqlalchemy").text("SELECT 1"))
        db_ok = True
    except Exception:
        db_ok = False
    return {"service": "notification-svc", "consumer": "alive" if fresh else "stale",
            "database": "ok" if db_ok else "down",
            "status": "healthy" if fresh and db_ok else "unhealthy"}


@app.get("/digests", dependencies=[Depends(verify_key)])
def digests(limit: int = Query(50, ge=1, le=200)):
    with EngineHolder.session() as db:
        rows = db.query(Digest).order_by(Digest.created_at.desc()).limit(limit).all()
        return [{"id": r.id, "tenant_id": r.tenant_id, "period": r.period,
                 "count": len(r.student_ids), "message": r.message,
                 "sent": r.sent, "created_at": r.created_at} for r in rows]


@app.get("/digests/{digest_id}", dependencies=[Depends(verify_key)])
def digest_detail(digest_id: str):
    with EngineHolder.session() as db:
        row = db.get(Digest, digest_id[:64])
        if not row:
            raise HTTPException(status_code=404, detail="digest not found")
        return {"id": row.id, "tenant_id": row.tenant_id, "period": row.period,
                "student_ids": row.student_ids, "details": row.details,
                "message": row.message, "sent": row.sent}


@app.post("/digests/{digest_id}/send", dependencies=[Depends(verify_key)])
def send(digest_id: str):
    result = send_digest(digest_id[:64])
    if result == "not_found":
        raise HTTPException(status_code=404, detail="digest not found")
    return {"result": result}
