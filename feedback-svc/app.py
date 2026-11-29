"""Stores teacher interventions and outcomes — the feedback loop for retraining."""
import uuid
from fastapi import FastAPI
from pydantic import BaseModel

from common.db import Base, EngineHolder, Intervention, Outcome

app = FastAPI(title="feedback-svc", version="1.0")


class InterventionInput(BaseModel):
    tenant_id: str
    student_id: str
    teacher_id: str | None = None
    kind: str = "meeting"
    note: str = ""


class OutcomeInput(BaseModel):
    tenant_id: str
    student_id: str
    exam_id: str | None = None
    passed: bool
    dropped: bool = False


@app.on_event("startup")
def startup():
    Base.metadata.create_all(EngineHolder.engine(), tables=[
        t for t in Base.metadata.sorted_tables if t.name in {"interventions", "outcomes", "student_features"}
    ])


@app.get("/health")
def health():
    return {"service": "feedback-svc", "status": "running"}


@app.post("/interventions")
def add_intervention(body: InterventionInput):
    with EngineHolder.session() as db:
        row = Intervention(id=str(uuid.uuid4()), **body.model_dump())
        db.add(row)
        db.commit()
        return {"id": row.id, "student_id": row.student_id, "kind": row.kind, "created_at": row.created_at}


@app.post("/outcomes")
def add_outcome(body: OutcomeInput):
    with EngineHolder.session() as db:
        row = Outcome(id=str(uuid.uuid4()), **body.model_dump())
        db.add(row)
        db.commit()
        return {"id": row.id, "student_id": row.student_id, "passed": row.passed, "dropped": row.dropped}


@app.get("/feedback/{student_id}")
def for_student(student_id: str):
    with EngineHolder.session() as db:
        interventions = db.query(Intervention).filter_by(student_id=student_id).all()
        outcomes = db.query(Outcome).filter_by(student_id=student_id).all()
        return {
            "student_id": student_id,
            "interventions": [{"id": i.id, "kind": i.kind, "note": i.note, "created_at": i.created_at}
                              for i in interventions],
            "outcomes": [{"id": o.id, "passed": o.passed, "dropped": o.dropped,
                          "recorded_at": o.recorded_at} for o in outcomes],
        }


@app.get("/training-data")
def training_data(limit: int = 5000):
    """Joined feature/outcome rows used by risk-model retraining."""
    with EngineHolder.session() as db:
        from common.db import StudentFeature

        rows = db.query(Outcome, StudentFeature).join(
            StudentFeature, Outcome.student_id == StudentFeature.student_id).limit(limit).all()
        return [{
            "student_id": outcome.student_id,
            "features": {
                "attendance_pct": feature.attendance_pct,
                "fee_delinquency_days": feature.fee_delinquency_days,
                "mark_trend_vs_batch": feature.mark_trend_vs_batch,
                "batch_rank": feature.batch_rank,
            },
            "label": 1 if (outcome.dropped or not outcome.passed) else 0,
        } for outcome, feature in rows]


@app.get("/summary")
def summary():
    with EngineHolder.session() as db:
        return {
            "interventions": db.query(Intervention).count(),
            "outcomes": db.query(Outcome).count(),
        }
