"""Read-only risk trend dashboards for teachers and administrators."""
from fastapi import FastAPI, Query
from fastapi.responses import FileResponse

from common.db import EngineHolder, RiskScore, StudentFeature

app = FastAPI(title="report-svc", version="1.0")


def to_dict(row):
    return {
        "student_id": row.student_id, "tenant_id": row.tenant_id,
        "score": row.score, "level": row.level, "factors": row.factors,
        "model_version": row.model_version, "scored_at": row.scored_at,
    }


@app.on_event("startup")
def startup():
    from common.db import Base

    Base.metadata.create_all(EngineHolder.engine(), tables=[
        t for t in Base.metadata.sorted_tables if t.name in {"risk_scores"}
    ])


@app.get("/", include_in_schema=False)
def dashboard():
    return FileResponse("/app/static/index.html")


@app.get("/health")
def health():
    return {"service": "report-svc", "status": "running"}


@app.get("/risk/latest")
def latest(tenant_id: str | None = None, level: str | None = None, limit: int = Query(50, le=500)):
    with EngineHolder.session() as db:
        query = db.query(RiskScore)
        if tenant_id:
            query = query.filter(RiskScore.tenant_id == tenant_id)
        if level:
            query = query.filter(RiskScore.level == level)
        rows = query.order_by(RiskScore.scored_at.desc()).limit(limit).all()
        return [to_dict(r) for r in rows]


@app.get("/risk/history/{student_id}")
def history(student_id: str, limit: int = Query(100, le=500)):
    with EngineHolder.session() as db:
        rows = db.query(RiskScore).filter(RiskScore.student_id == student_id) \
            .order_by(RiskScore.scored_at.desc()).limit(limit).all()
        return [to_dict(r) for r in rows]


@app.get("/risk/summary")
def summary(tenant_id: str | None = None):
    with EngineHolder.session() as db:
        query = db.query(RiskScore)
        if tenant_id:
            query = query.filter(RiskScore.tenant_id == tenant_id)
        rows = query.all()
        buckets = {name: 0 for name in ("low", "medium", "high", "critical")}
        for row in rows:
            buckets[row.level] = buckets.get(row.level, 0) + 1
        return {
            "total_scores": len(rows),
            "students": len({r.student_id for r in rows}),
            "by_level": buckets,
            "average_score": round(sum(r.score for r in rows) / len(rows), 2) if rows else 0,
        }


@app.get("/features/{student_id}")
def features(student_id: str):
    with EngineHolder.session() as db:
        row = db.get(StudentFeature, student_id)
        if not row:
            return {"error": "not found"}
        return {
            "student_id": row.student_id, "attendance_pct": row.attendance_pct,
            "attendance_sessions": row.attendance_sessions,
            "fee_delinquency_days": row.fee_delinquency_days,
            "mark_trend_vs_batch": row.mark_trend_vs_batch,
            "batch_rank": row.batch_rank, "avg_score": row.avg_score,
            "updated_at": row.updated_at,
        }
