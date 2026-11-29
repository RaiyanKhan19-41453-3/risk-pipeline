"""Consumes platform events and maintains per-student feature rows."""
import json
import logging
import time
from datetime import datetime, timezone

from confluent_kafka import KafkaError
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from common.db import (
    AttendanceFact, Base, EngineHolder, FeeFact, MarkFact, ProcessedEvent, StudentFeature, utcnow,
)
from common.kafka import envelope, field, make_consumer, make_producer, publish

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("feature-pipeline")
CONSUMER = "feature-pipeline"


def parse_ts(value, fallback=None):
    if not value:
        return fallback or utcnow()
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return fallback or utcnow()


def apply_event(db: Session, topic: str, env: dict) -> list[str]:
    """Materialise one platform event into facts. Returns affected student ids."""
    data = env["data"]
    tenant = str(env["tenant_id"] or "unknown")
    at = parse_ts(env["occurred_at"])
    affected: list[str] = []

    if topic == "attendance.recorded":
        students = [str(s) for s in (field(data, "StudentIds", "studentIds", default=[]) or [])]
        absent = {str(s) for s in (field(data, "AbsentStudents", "absentStudents", default=[]) or [])}
        batch = str(field(data, "BatchId", "batchId", default="") or "")
        for sid in students:
            db.add(AttendanceFact(tenant_id=tenant, student_id=sid, batch_id=batch,
                                  present=sid not in absent, occurred_at=at))
            affected.append(sid)

    elif topic == "invoice.paid":
        sid = field(data, "StudentId", "studentId")
        if sid:
            db.add(FeeFact(tenant_id=tenant, student_id=str(sid), kind="paid",
                           amount=float(field(data, "Amount", "amount", default=0) or 0),
                           occurred_at=parse_ts(field(data, "PaidAt", "paidAt"), at)))
            affected.append(str(sid))

    elif topic == "invoice.overdue":
        sid = field(data, "StudentId", "studentId")
        if sid:
            db.add(FeeFact(tenant_id=tenant, student_id=str(sid), kind="overdue",
                           amount=float(field(data, "Outstanding", "outstanding", default=0) or 0),
                           occurred_at=parse_ts(field(data, "DueDate", "dueDate"), at)))
            affected.append(str(sid))

    elif topic == "result.published":
        scores = field(data, "Scores", "scores", default=[]) or []
        candidates = field(data, "CandidateIds", "candidateIds", default=[]) or []
        exam = str(field(data, "ExamId", "examId", default="") or "")
        for item in scores:
            sid = field(item, "CandidateId", "candidateId")
            score = field(item, "Score", "score")
            if sid and score is not None:
                db.add(MarkFact(tenant_id=tenant, student_id=str(sid), exam_id=exam,
                                score=float(score), occurred_at=at))
                affected.append(str(sid))
        for sid in candidates:
            if str(sid) not in affected:
                affected.append(str(sid))  # ensure a feature row exists even without a score
    return list(dict.fromkeys(affected))


def recompute(db: Session, tenant: str, students: list[str]) -> dict[str, dict]:
    """Recalculate the four features from the fact tables."""
    marks = db.query(MarkFact).filter(MarkFact.tenant_id == tenant).all()
    by_student: dict[str, list[float]] = {}
    for mark in marks:
        by_student.setdefault(mark.student_id, []).append(mark.score)
    avgs = {sid: sum(scores) / len(scores) for sid, scores in by_student.items()}
    ranked = sorted(avgs.items(), key=lambda item: -item[1])
    ranks = {sid: round((len(ranked) - i) / len(ranked), 4) for i, (sid, _) in enumerate(ranked)}
    cohort = sum(avgs.values()) / len(avgs) if avgs else 0.0

    result: dict[str, dict] = {}
    now = utcnow()
    for sid in students:
        attendance = db.query(AttendanceFact).filter_by(tenant_id=tenant, student_id=sid).all()
        pct = round(100.0 * sum(1 for a in attendance if a.present) / len(attendance), 2) if attendance else 0.0

        fees = db.query(FeeFact).filter_by(tenant_id=tenant, student_id=sid).order_by(FeeFact.occurred_at).all()
        delinquency = 0.0
        for i, fact in enumerate(fees):
            if fact.kind != "overdue":
                continue
            cleared = any(later.kind == "paid" and later.occurred_at >= fact.occurred_at
                          for later in fees[i + 1:])
            if not cleared:
                delinquency = max(delinquency, (now - fact.occurred_at).total_seconds() / 86400)

        avg = avgs.get(sid, 0.0)
        features = {
            "student_id": sid,
            "tenant_id": tenant,
            "attendance_pct": pct,
            "attendance_sessions": len(attendance),
            "fee_delinquency_days": round(delinquency, 2),
            "mark_trend_vs_batch": round(avg - cohort, 2),
            "batch_rank": ranks.get(sid, 0.0),
            "avg_score": round(avg, 2),
            "updated_at": now,
        }
        row = db.get(StudentFeature, sid)
        if row is None:
            db.add(StudentFeature(**features))
        else:
            for key, value in features.items():
                setattr(row, key, value)
        result[sid] = features
    return result


def main():
    engine = EngineHolder.engine()
    Base.metadata.create_all(engine, tables=[t for t in Base.metadata.sorted_tables if t.name in {
        "student_features", "processed_events", "attendance_facts", "fee_facts", "mark_facts"
    }])
    consumer = make_consumer(CONSUMER, [
        "attendance.recorded", "invoice.paid", "invoice.overdue", "result.published"
    ])
    producer = make_producer()
    log.info("feature-pipeline ready")
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                log.error("Kafka error: %s", msg.error())
            continue
        env = envelope(msg)
        with EngineHolder.session() as db:
            try:
                db.add(ProcessedEvent(topic=msg.topic(), partition=msg.partition(),
                                      offset=msg.offset(), consumer=CONSUMER))
                db.flush()
            except IntegrityError:
                db.rollback()
                consumer.commit(msg)
                continue

            students = apply_event(db, msg.topic(), env)
            tenant = str(env["tenant_id"] or "unknown")
            db.flush()
            features = recompute(db, tenant, students)
            db.commit()
            consumer.commit(msg)

            for sid, values in features.items():
                publish(producer, "student.features_ready", sid, {
                    "eventId": env["event_id"], "tenantId": tenant,
                    "studentId": sid, "features": values,
                })
            if features:
                log.info("Updated %d feature rows from %s", len(features), msg.topic())


if __name__ == "__main__":
    main()
