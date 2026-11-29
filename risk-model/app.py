"""Scores student features with XGBoost and publishes student.risk_scored."""
import hashlib
import json
import logging
import os
import threading
import time
import uuid

import numpy as np
import xgboost as xgb
from fastapi import Depends, FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, FiniteFloat

from common.auth import verify_key
from common.db import Base, EngineHolder, RiskScore, migrate, utcnow
from common.kafka import (
    dead_letter, enqueue, envelope, make_consumer, make_producer, mark_processed,
    relay_outbox_forever, safe_float, safe_id,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("risk-model")
MODEL_DIR = os.getenv("MODEL_DIR", "/app/model")
FEATURES = ["attendance_pct", "fee_delinquency_days", "mark_trend_vs_batch", "batch_rank"]
CONSUMER = "risk-model"
HEARTBEAT = {"at": time.time(), "ok": True}
_retrain_lock = threading.Lock()

app = FastAPI(title="risk-model", version="1.0")


@app.exception_handler(RequestValidationError)
async def validation_handler(request: Request, exc: RequestValidationError):
    # Do not echo input values: non-finite floats make JSON rendering fail with 500.
    errors = [{"loc": e.get("loc", []), "msg": e.get("msg", "invalid"),
               "type": e.get("type", "value_error")} for e in exc.errors()]
    return JSONResponse(status_code=422, content={"detail": errors})
_model: xgb.XGBClassifier | None = None
_model_version = "unavailable"


def load_model():
    global _model, _model_version
    path = os.path.join(MODEL_DIR, "risk_model.json")
    meta_path = os.path.join(MODEL_DIR, "risk_model.meta.json")
    if not os.path.exists(path):
        _model, _model_version = None, "fallback"
        return
    model = xgb.XGBClassifier()
    model.load_model(path)
    names = list(getattr(model, "feature_names", None) or FEATURES)
    if names != FEATURES:
        raise RuntimeError(f"model feature mismatch: {names} != {FEATURES}")
    _model = model
    if os.path.exists(meta_path):
        meta = json.load(open(meta_path))
        _model_version = f"xgb-{hashlib.sha256(open(path, 'rb').read()).hexdigest()[:12]}"
        if meta.get("features") != FEATURES:
            raise RuntimeError("model metadata feature mismatch")
    else:
        _model_version = f"xgb-{hashlib.sha256(open(path, 'rb').read()).hexdigest()[:12]}"
    log.info("loaded %s", _model_version)


def vector(features: dict) -> np.ndarray:
    values = [safe_float(features.get(name), low=0, high=1e6) for name in FEATURES]
    values[0] = min(values[0], 100.0)
    values[1] = min(values[1], 90.0)
    values[2] = max(-40.0, min(values[2], 40.0))
    values[3] = max(0.0, min(values[3], 1.0))
    return np.asarray([values], dtype=float)


def level_of(value: float) -> str:
    return "critical" if value >= 80 else "high" if value >= 60 else "medium" if value >= 30 else "low"


def heuristic(features: dict) -> float:
    attendance, delinquency, trend, rank = vector(features)[0]
    # Rank 1.0 = top of batch, so a higher rank must REDUCE risk.
    logit = (-1.8 + 3.0 * (100 - attendance) / 100 + 1.8 * delinquency / 90
             + 0.6 * (-trend) / 40 - 0.3 * rank)
    return float(1 / (1 + np.exp(-logit)))


def score(features: dict) -> tuple[float, dict, str]:
    probability = float(_model.predict_proba(vector(features))[0, 1]) if _model else heuristic(features)
    probability = float(np.clip(probability, 0.0, 1.0))
    values = vector(features)[0]
    factors = {
        "low_attendance": round(max(0, 100 - values[0]) / 100, 3),
        "fee_delinquency": round(values[1] / 90, 3),
        "below_batch_average": round(max(0, -values[2]) / 40, 3),
        "low_batch_rank": round(1 - values[3], 3),
    }
    value = round(probability * 100, 2)
    return value, factors, level_of(value)


def process(msg, consumer) -> None:
    env = envelope(msg)
    student_key = f"{env.get('event_id', '')}:{safe_id((env.get('data') or {}).get('studentId') or (msg.key().decode() if msg.key() else None))}"
    if not mark_processed(msg, CONSUMER, student_key):
        consumer.commit(msg)
        return
    data = env.get("data") or {}
    sid = safe_id(data.get("studentId") or (msg.key().decode() if msg.key() else None))
    features = data.get("features")
    if not sid or not isinstance(features, dict):
        raise ValueError("missing student id or features")
    value, factors, level = score(features)
    tenant = env["tenant_id"] or safe_id(data.get("tenantId"))
    if not tenant:
        raise ValueError("missing tenant id")
    with EngineHolder.session() as db:
        db.add(RiskScore(id=str(uuid.uuid4()), tenant_id=tenant, student_id=sid,
                         score=value, level=level, factors=factors,
                         model_version=_model_version, scored_at=utcnow()))
        enqueue(db, "student.risk_scored", sid, {
            "eventId": f"{env['event_id']}:{sid}", "tenantId": tenant, "studentId": sid,
            "score": value, "level": level, "factors": factors,
            "modelVersion": _model_version,
        })
        db.commit()
    consumer.commit(msg)
    HEARTBEAT.update(at=time.time(), ok=True)
    log.info("scored %s -> %s (%s)", sid, value, level)


def consume_forever():
    consumer = make_consumer(CONSUMER, ["student.features_ready"])
    producer = make_producer()
    log.info("risk-model consumer ready")
    while True:
        HEARTBEAT["at"] = time.time()
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            log.error("Kafka error: %s", msg.error())
            continue
        try:
            process(msg, consumer)
        except Exception as exc:
            log.exception("failed to score message")
            try:
                dead_letter(producer, msg, CONSUMER, exc)
            except Exception:
                log.exception("dead-letter failed")
            consumer.commit(msg)


class FeatureInput(BaseModel):
    attendance_pct: FiniteFloat = 0
    fee_delinquency_days: FiniteFloat = 0
    mark_trend_vs_batch: FiniteFloat = 0
    batch_rank: FiniteFloat = 0


@app.on_event("startup")
def startup():
    migrate()
    Base.metadata.create_all(EngineHolder.engine(), tables=[
        t for t in Base.metadata.sorted_tables
        if t.name in {"risk_scores", "processed_events", "processed_event_ids", "outbox_events"}
    ])
    load_model()
    threading.Thread(target=consume_forever, daemon=True).start()
    threading.Thread(target=relay_outbox_forever, daemon=True).start()


@app.get("/health")
def health():
    fresh = time.time() - HEARTBEAT["at"] < 90
    try:
        with EngineHolder.session() as db:
            db.execute(__import__("sqlalchemy").text("SELECT 1"))
        db_ok = True
    except Exception:
        db_ok = False
    return {"service": "risk-model", "model": _model_version,
            "consumer": "alive" if fresh else "stale", "database": "ok" if db_ok else "down",
            "status": "healthy" if fresh and db_ok else "unhealthy"}


@app.post("/predict", dependencies=[Depends(verify_key)])
def predict(features: FeatureInput):
    value, factors, level = score(features.model_dump())
    return {"score": value, "level": level, "factors": factors, "model": _model_version}


@app.post("/retrain", dependencies=[Depends(verify_key)])
def retrain():
    if not _retrain_lock.acquire(blocking=False):
        return {"retrained": False, "reason": "retrain already running"}
    try:
        from train import main as train_main

        train_main()
        load_model()
        meta = json.load(open(os.path.join(MODEL_DIR, "risk_model.meta.json")))
        return {"retrained": True, "metadata": meta, "model": _model_version}
    finally:
        _retrain_lock.release()
