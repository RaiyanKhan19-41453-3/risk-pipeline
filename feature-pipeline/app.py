"""Consumes platform events and maintains per-student feature rows.

Every database effect and its downstream events are committed in one transaction; a separate
relay publishes the outbox rows. Malformed messages are dead-lettered instead of killing the
consumer.
"""
import logging
import threading
import time
import uuid

from confluent_kafka import KafkaError
from sqlalchemy.exc import IntegrityError

from common.db import (
    AttendanceFact, Base, EngineHolder, FeeFact, MarkFact, StudentFeature, migrate, utcnow,
)
from common.kafka import (
    dead_letter, enqueue, envelope, field, make_consumer, make_producer, mark_processed, parse_ts,
    relay_outbox_forever,
    safe_float, safe_id, safe_list,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("feature-pipeline")
CONSUMER = "feature-pipeline"
TOPICS = ["attendance.recorded", "invoice.paid", "invoice.overdue", "result.published"]
HEARTBEAT = {"at": time.time(), "ok": True}


def student_batch(db, tenant: str, student: str) -> str:
    fact = db.query(AttendanceFact.batch_id).filter_by(tenant_id=tenant, student_id=student) \
        .order_by(AttendanceFact.occurred_at.desc()).first()
    return fact[0] if fact and fact[0] else "default"


def apply_event(db, topic: str, env: dict) -> list[str]:
    """Materialise one validated platform event into facts. Returns affected student ids."""
    data = env["data"]
    tenant = env["tenant_id"]
    if not tenant:
        raise ValueError("missing tenant id")
    at = parse_ts(env["occurred_at"])
    event_id = env["event_id"] or str(uuid.uuid4())
    affected: list[str] = []

    def remember(sid):
        sid = safe_id(sid)
        if sid:
            affected.append(sid)

    if topic == "attendance.recorded":
        absent = {safe_id(s) for s in safe_list(field(data, "AbsentStudents", "absentStudents"))}
        batch = safe_id(field(data, "BatchId", "batchId"))
        for raw in safe_list(field(data, "StudentIds", "studentIds")):
            sid = safe_id(raw)
            if not sid:
                continue
            if len([a for a in affected if a == sid]) > 0:
                continue
            db.add(AttendanceFact(tenant_id=tenant, student_id=sid, batch_id=batch,
                                  present=sid not in absent, source_event_id=f"{event_id}:{sid}",
                                  occurred_at=at))
            remember(sid)

    elif topic == "invoice.paid":
        sid = safe_id(field(data, "StudentId", "studentId"))
        if sid:
            db.add(FeeFact(tenant_id=tenant, student_id=sid, kind="paid",
                           amount=safe_float(field(data, "Amount", "amount"), low=0, high=1e12),
                           invoice_id=safe_id(field(data, "InvoiceId", "invoiceId")) or f"student:{sid}",
                           source_event_id=event_id,
                           occurred_at=parse_ts(field(data, "PaidAt", "paidAt"), at)))
            remember(sid)

    elif topic == "invoice.overdue":
        sid = safe_id(field(data, "StudentId", "studentId"))
        if sid:
            db.add(FeeFact(tenant_id=tenant, student_id=sid, kind="overdue",
                           amount=safe_float(field(data, "Outstanding", "outstanding"), low=0, high=1e12),
                           invoice_id=safe_id(field(data, "InvoiceId", "invoiceId")) or f"student:{sid}",
                           source_event_id=event_id,
                           occurred_at=parse_ts(field(data, "DueDate", "dueDate"), at)))
            remember(sid)

    elif topic == "result.published":
        exam = safe_id(field(data, "ExamId", "examId"))
        scores = safe_list(field(data, "Scores", "scores"))
        for item in scores:
            sid = safe_id(field(item, "CandidateId", "candidateId"))
            score = field(item, "Score", "score")
            if sid and score is None:
                continue
            if sid:
                db.add(MarkFact(tenant_id=tenant, student_id=sid, exam_id=exam,
                                batch_id=student_batch(db, tenant, sid),
                                score=safe_float(score, low=-1000, high=10000),
                                source_event_id=f"{event_id}:{sid}",
                                occurred_at=at))
                remember(sid)
    return list(dict.fromkeys(affected))


def fee_delinquency(db, tenant: str, student: str, now) -> float:
    """Days since the oldest unpaid overdue invoice, not cleared by an unrelated small payment."""
    fees = db.query(FeeFact).filter_by(tenant_id=tenant, student_id=sid_key(student)).all()
    by_invoice: dict[str, list[FeeFact]] = {}
    for fact in fees:
        by_invoice.setdefault(fact.invoice_id or f"student:{student}", []).append(fact)

    worst = 0.0
    for rows in by_invoice.values():
        rows.sort(key=lambda f: f.occurred_at)
        outstanding = 0.0
        oldest_unpaid = None
        for fact in rows:
            if fact.kind == "overdue":
                if outstanding <= 0:
                    oldest_unpaid = fact.occurred_at
                outstanding += fact.amount
            else:
                outstanding -= fact.amount
                if outstanding <= 0:
                    oldest_unpaid = None
                    outstanding = 0.0
        if oldest_unpaid is not None:
            worst = max(worst, (now - oldest_unpaid).total_seconds() / 86400)
    return round(worst, 2)


def sid_key(student: str) -> str:
    return student[:64]


def recompute(db, tenant: str) -> dict[str, dict]:
    """Recompute every student in the tenant: cohort changes must refresh all ranks."""
    students = {r[0] for r in db.query(StudentFeature.student_id)
                .filter(StudentFeature.tenant_id == tenant).all()}
    students |= {r[0] for r in db.query(AttendanceFact.student_id)
                 .filter(AttendanceFact.tenant_id == tenant).all()}
    students |= {r[0] for r in db.query(FeeFact.student_id)
                 .filter(FeeFact.tenant_id == tenant).all()}
    students |= {r[0] for r in db.query(MarkFact.student_id)
                 .filter(MarkFact.tenant_id == tenant).all()}
    if not students:
        return {}

    marks = db.query(MarkFact).filter(MarkFact.tenant_id == tenant).all()
    by_group: dict[tuple[str, str], list[float]] = {}
    for mark in marks:
        by_group.setdefault((mark.batch_id or "default", mark.student_id), []).append(mark.score)
    averages: dict[tuple[str, str], float] = {
        key: sum(values) / len(values) for key, values in by_group.items()
    }
    cohorts: dict[str, list[float]] = {}
    for (batch, _), avg in averages.items():
        cohorts.setdefault(batch, []).append(avg)
    cohort_avg = {batch: sum(v) / len(v) for batch, v in cohorts.items()}
    ranks: dict[tuple[str, str], float] = {}
    for batch, values in cohorts.items():
        ordered = sorted(values, reverse=True)
        for (b, student), avg in averages.items():
            if b == batch:
                ranks[(b, student)] = round((len(ordered) - ordered.index(avg)) / len(ordered), 4)

    attendance_rows = db.query(AttendanceFact).filter(AttendanceFact.tenant_id == tenant).all()
    attendance_by_student: dict[str, list[AttendanceFact]] = {}
    for row in attendance_rows:
        attendance_by_student.setdefault(row.student_id, []).append(row)

    now = utcnow()
    result: dict[str, dict] = {}
    for student in students:
        student = sid_key(student)
        attendance = attendance_by_student.get(student, [])
        pct = round(100.0 * sum(1 for a in attendance if a.present) / len(attendance), 2) if attendance else 0.0
        batch = (attendance[0].batch_id if attendance else None) or "default"
        avg = averages.get((student_batch(db, tenant, student), student),
                           averages.get((batch, student), 0.0))
        base_batch = student_batch(db, tenant, student)
        features = {
            "student_id": student, "tenant_id": tenant,
            "attendance_pct": pct, "attendance_sessions": len(attendance),
            "fee_delinquency_days": fee_delinquency(db, tenant, student, now),
            "mark_trend_vs_batch": round(avg - cohort_avg.get(base_batch, 0.0), 2),
            "batch_rank": ranks.get((base_batch, student), 0.0),
            "avg_score": round(avg, 2), "updated_at": now,
        }
        row = db.query(StudentFeature).filter_by(tenant_id=tenant, student_id=student).first()
        if row is None:
            db.add(StudentFeature(**features))
        else:
            for key, value in features.items():
                setattr(row, key, value)
        result[student] = features
    return result


def process(msg, consumer, producer) -> None:
    env = envelope(msg)
    seen = mark_processed(msg, CONSUMER, env.get("event_id", ""))
    log.info("received %s offset=%d event=%s seen=%s", msg.topic(), msg.offset(), env.get("event_id"), seen)
    if not seen:
        consumer.commit(msg)
        return
    if not env or not env["data"]:
        raise ValueError("malformed event envelope")
    with EngineHolder.session() as db:
        try:
            affected = apply_event(db, msg.topic(), env)
            db.flush()
        except IntegrityError as exc:
            log.warning("integrity conflict on %s offset=%d: %s", msg.topic(), msg.offset(), exc)
            # Same business event already materialised at a different Kafka offset.
            db.rollback()
            consumer.commit(msg)
            return
        features = recompute(db, env["tenant_id"])
        for sid, values in features.items():
            enqueue(db, "student.features_ready", sid, {
                "eventId": f"{env['event_id']}:{sid}", "tenantId": env["tenant_id"],
                "studentId": sid, "features": values,
            })
        db.commit()
    consumer.commit(msg)
    HEARTBEAT.update(at=time.time(), ok=True)
    log.info("recomputed %d students from %s (%d affected)", len(features), msg.topic(), len(affected))


def main():
    migrate()
    Base.metadata.create_all(EngineHolder.engine(), tables=[
        t for t in Base.metadata.sorted_tables if t.name in {
            "student_features", "processed_events", "attendance_facts", "fee_facts",
            "mark_facts", "outbox_events",
        }
    ])
    threading.Thread(target=relay_outbox_forever, daemon=True).start()
    consumer = make_consumer(CONSUMER, TOPICS)
    producer = make_producer()
    log.info("feature-pipeline ready")
    while True:
        HEARTBEAT["at"] = time.time()
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                log.error("Kafka error: %s", msg.error())
            continue
        try:
            process(msg, consumer, producer)
        except Exception as exc:
            log.exception("failed to process %s offset %d", msg.topic(), msg.offset())
            try:
                dead_letter(producer, msg, CONSUMER, exc)
            except Exception:
                log.exception("dead-letter failed")
            consumer.commit(msg)


if __name__ == "__main__":
    main()
