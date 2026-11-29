"""Teacher feedback store: interventions, outcomes and retraining data."""
import uuid
from fastapi import Depends, FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, field_validator
from sqlalchemy import text

from common.auth import verify_key
from common.db import Base, EngineHolder, Intervention, Outcome, StudentFeature, migrate

app = FastAPI(title="feedback-svc", version="1.0")


def clean(value: str) -> str:
    return value.strip()[:64]


class InterventionInput(BaseModel):
    tenant_id: str = Field(min_length=1, max_length=64)
    student_id: str = Field(min_length=1, max_length=64)
    teacher_id: str | None = Field(default=None, max_length=64)
    kind: str = Field(default="meeting", max_length=40)
    note: str = Field(default="", max_length=2000)

    @field_validator("tenant_id", "student_id")
    @classmethod
    def strip_ids(cls, v):
        return clean(v)


class OutcomeInput(BaseModel):
    tenant_id: str = Field(min_length=1, max_length=64)
    student_id: str = Field(min_length=1, max_length=64)
    exam_id: str | None = Field(default=None, max_length=64)
    passed: bool
    dropped: bool = False

    @field_validator("tenant_id", "student_id")
    @classmethod
    def strip_ids(cls, v):
        return clean(v)


@app.on_event("startup")
def startup():
    migrate()
    Base.metadata.create_all(EngineHolder.engine(), tables=[
        t for t in Base.metadata.sorted_tables
        if t.name in {"interventions", "outcomes", "student_features"}
    ])


@app.get("/health")
def health():
    try:
        with EngineHolder.session() as db:
            db.execute(text("SELECT 1"))
        return {"service": "feedback-svc", "status": "healthy"}
    except Exception:
        return JSONResponse(status_code=503, content={"service": "feedback-svc", "status": "unhealthy"})


@app.post("/interventions", dependencies=[Depends(verify_key)])
def add_intervention(body: InterventionInput):
    with EngineHolder.session() as db:
        row = Intervention(id=str(uuid.uuid4()), tenant_id=body.tenant_id,
                           student_id=body.student_id, teacher_id=body.teacher_id,
                           kind=body.kind, note=body.note)
        db.add(row)
        db.commit()
        return {"id": row.id, "student_id": row.student_id, "kind": row.kind,
                "created_at": row.created_at}


@app.post("/outcomes", dependencies=[Depends(verify_key)])
def add_outcome(body: OutcomeInput):
    with EngineHolder.session() as db:
        row = Outcome(id=str(uuid.uuid4()), tenant_id=body.tenant_id,
                      student_id=body.student_id, exam_id=body.exam_id,
                      passed=body.passed, dropped=body.dropped)
        db.add(row)
        db.commit()
        return {"id": row.id, "student_id": row.student_id, "passed": row.passed,
                "dropped": row.dropped}


@app.get("/feedback/{student_id}", dependencies=[Depends(verify_key)])
def for_student(student_id: str, tenant_id: str):
    sid = clean(student_id)
    with EngineHolder.session() as db:
        interventions = db.query(Intervention).filter(Intervention.student_id == sid)
        outcomes = db.query(Outcome).filter(Outcome.student_id == sid)
        interventions = interventions.filter(Intervention.tenant_id == clean(tenant_id))
        outcomes = outcomes.filter(Outcome.tenant_id == clean(tenant_id))
        return {
            "student_id": sid,
            "interventions": [{"id": i.id, "kind": i.kind, "note": i.note,
                               "created_at": i.created_at}
                              for i in interventions.limit(200).all()],
            "outcomes": [{"id": o.id, "passed": o.passed, "dropped": o.dropped,
                          "recorded_at": o.recorded_at} for o in outcomes.limit(200).all()],
        }


@app.get("/training-data", dependencies=[Depends(verify_key)])
def training_data(limit: int = Query(500, ge=1, le=5000), tenant_id: str = ""):
    with EngineHolder.session() as db:
        query = db.query(Outcome, StudentFeature).join(
            StudentFeature, (Outcome.tenant_id == StudentFeature.tenant_id) &
            (Outcome.student_id == StudentFeature.student_id))
        if not tenant_id:
            raise HTTPException(status_code=422, detail="tenant_id is required")
        query = query.filter(Outcome.tenant_id == clean(tenant_id))
        rows = query.order_by(Outcome.recorded_at.desc()).limit(limit).all()
        return [{"student_id": outcome.student_id, "tenant_id": outcome.tenant_id,
                 "features": {"attendance_pct": feature.attendance_pct,
                              "fee_delinquency_days": feature.fee_delinquency_days,
                              "mark_trend_vs_batch": feature.mark_trend_vs_batch,
                              "batch_rank": feature.batch_rank},
                 "label": 1 if (outcome.dropped or not outcome.passed) else 0}
                for outcome, feature in rows]


@app.get("/summary", dependencies=[Depends(verify_key)])
def summary():
    with EngineHolder.session() as db:
        return {"interventions": db.query(Intervention).count(),
                "outcomes": db.query(Outcome).count()}
