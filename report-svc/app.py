"""Read-only risk trend dashboards. All data endpoints require the pipeline API key."""
from fastapi import Depends, FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from common.auth import verify_key
from common.db import EngineHolder, RiskScore, StudentFeature
from sqlalchemy import text

app = FastAPI(title="report-svc", version="1.0")
app.mount("/assets", StaticFiles(directory="/app/static"), name="assets")


def to_dict(row):
    return {
        "student_id": row.student_id, "tenant_id": row.tenant_id,
        "score": row.score, "level": row.level, "factors": row.factors,
        "model_version": row.model_version, "scored_at": row.scored_at,
    }


@app.on_event("startup")
def startup():
    from common.db import Base, migrate

    migrate()
    Base.metadata.create_all(EngineHolder.engine(), tables=[
        t for t in Base.metadata.sorted_tables if t.name in {"risk_scores"}
    ])


@app.get("/", include_in_schema=False)
def dashboard():
    response = FileResponse("/app/static/index.html")
    response.headers["Content-Security-Policy"] = (
        "default-src 'self'; script-src 'self'; style-src 'self'; "
        "connect-src 'self'; img-src 'self' data:; frame-ancestors 'none'"
    )
    return response


@app.get("/health")
def health():
    try:
        with EngineHolder.session() as db:
            db.execute(text("SELECT 1"))
        return {"service": "report-svc", "status": "healthy"}
    except Exception:
        return JSONResponse(status_code=503, content={"service": "report-svc", "status": "unhealthy"})


@app.get("/risk/latest", dependencies=[Depends(verify_key)])
def latest(tenant_id: str | None = None, level: str | None = None,
           limit: int = Query(50, ge=1, le=500)):
    with EngineHolder.session() as db:
        query = db.query(RiskScore)
        if tenant_id:
            query = query.filter(RiskScore.tenant_id == tenant_id[:64])
        if level:
            query = query.filter(RiskScore.level == level[:20])
        rows = query.order_by(RiskScore.scored_at.desc()).limit(limit).all()
        return [to_dict(r) for r in rows]


@app.get("/risk/history/{student_id}", dependencies=[Depends(verify_key)])
def history(student_id: str, tenant_id: str | None = None,
            limit: int = Query(100, ge=1, le=500)):
    with EngineHolder.session() as db:
        query = db.query(RiskScore).filter(RiskScore.student_id == student_id[:64])
        if tenant_id:
            query = query.filter(RiskScore.tenant_id == tenant_id[:64])
        rows = query.order_by(RiskScore.scored_at.desc()).limit(limit).all()
        return [to_dict(r) for r in rows]


@app.get("/risk/summary", dependencies=[Depends(verify_key)])
def summary(tenant_id: str | None = None):
    from sqlalchemy import func

    with EngineHolder.session() as db:
        query = db.query(RiskScore)
        if tenant_id:
            query = query.filter(RiskScore.tenant_id == tenant_id[:64])
        buckets = {name: 0 for name in ("low", "medium", "high", "critical")}
        total = 0
        accumulated = 0.0
        for level, count, avg in query.with_entities(
                RiskScore.level, func.count(), func.avg(RiskScore.score)) \
                .group_by(RiskScore.level).all():
            buckets[level] = int(count)
            total += int(count)
            accumulated += float(avg or 0) * int(count)
        student_count = query.with_entities(func.count(func.distinct(RiskScore.student_id))).scalar() or 0
        return {"total_scores": total, "students": int(student_count),
                "by_level": buckets,
                "average_score": round(accumulated / total, 2) if total else 0}


@app.get("/features/{student_id}", dependencies=[Depends(verify_key)])
def features(student_id: str, tenant_id: str | None = None):
    with EngineHolder.session() as db:
        query = db.query(StudentFeature).filter(StudentFeature.student_id == student_id[:64])
        if tenant_id:
            query = query.filter(StudentFeature.tenant_id == tenant_id[:64])
        row = query.first()
        if not row:
            raise HTTPException(status_code=404, detail="student not found")
        return {"student_id": row.student_id, "tenant_id": row.tenant_id,
                "attendance_pct": row.attendance_pct, "attendance_sessions": row.attendance_sessions,
                "fee_delinquency_days": row.fee_delinquency_days,
                "mark_trend_vs_batch": row.mark_trend_vs_batch, "batch_rank": row.batch_rank,
                "avg_score": row.avg_score, "updated_at": row.updated_at}
