"""Scores student features with XGBoost and publishes student.risk_scored."""
import json
import logging
import os
import threading
import time
import uuid
from pathlib import Path

import numpy as np
import xgboost as xgb
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from common.db import Base, EngineHolder, ProcessedEvent, RiskScore, utcnow
from common.kafka import envelope, make_consumer, make_producer, publish
from sqlalchemy.exc import IntegrityError

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("risk-model")
MODEL_DIR = Path(os.getenv("MODEL_DIR", "/app/model"))
FEATURES = ["attendance_pct", "fee_delinquency_days", "mark_trend_vs_batch", "batch_rank"]
MODEL_VERSION = os.getenv("MODEL_VERSION", "xgb-1.0")

app = FastAPI(title="risk-model", version="1.0")
_model: xgb.XGBClassifier | None = None


def load_model():
    global _model
    path = MODEL_DIR / "risk_model.json"
    if path.exists():
        model = xgb.XGBClassifier()
        model.load_model(str(path))
        _model = model
        log.info("loaded XGBoost model from %s", path)
    else:
        _model = None
        log.warning("no model found — using transparent fallback scorer")


def vector(features: dict) -> np.ndarray:
    return np.array([[float(features.get(name, 0) or 0) for name in FEATURES]])


def heuristic(features: dict) -> float:
    attendance = float(features.get("attendance_pct", 0) or 0)
    delinquency = float(features.get("fee_delinquency_days", 0) or 0)
    trend = float(features.get("mark_trend_vs_batch", 0) or 0)
    rank = float(features.get("batch_rank", 0) or 0)
    logit = -2.4 + 3.0 * (100 - attendance) / 100 + 1.6 * delinquency / 90 + 0.9 * (-trend) / 40 + 0.8 * rank
    return float(1 / (1 + np.exp(-logit)))


def score(features: dict) -> tuple[float, dict]:
    probability = float(_model.predict_proba(vector(features))[0, 1]) if _model else heuristic(features)
    factors = {
        "low_attendance": round(max(0, 100 - float(features.get("attendance_pct", 0))) / 100, 3),
        "fee_delinquency": round(min(90, float(features.get("fee_delinquency_days", 0))) / 90, 3),
        "below_batch_average": round(max(0, -float(features.get("mark_trend_vs_batch", 0))) / 40, 3),
        "low_batch_rank": round(float(features.get("batch_rank", 0)), 3),
    }
    value = round(probability * 100, 2)
    level = "critical" if value >= 80 else "high" if value >= 60 else "medium" if value >= 30 else "low"
    return value, factors


def consume_forever():
    consumer = make_consumer("risk-model", ["student.features_ready"])
    producer = make_producer()
    log.info("risk-model consumer ready")
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            log.error("Kafka error: %s", msg.error())
            continue
        env = envelope(msg)
        features = env["data"].get("features") or {}
        sid = env["data"].get("studentId")
        if not sid and msg.key():
            sid = msg.key().decode()
        sid = str(sid or "")
        if not sid or not features:
            consumer.commit(msg)
            continue
        with EngineHolder.session() as db:
            try:
                db.add(ProcessedEvent(topic=msg.topic(), partition=msg.partition(),
                                      offset=msg.offset(), consumer="risk-model"))
                db.flush()
            except IntegrityError:
                db.rollback()
                consumer.commit(msg)
                continue
            value, factors = score(features)
            db.add(RiskScore(
                id=str(uuid.uuid4()), tenant_id=str(env["tenant_id"] or "unknown"),
                student_id=sid, score=value, level=_level(value),
                factors=factors, model_version=MODEL_VERSION, scored_at=utcnow(),
            ))
            db.commit()
            consumer.commit(msg)
        publish(producer, "student.risk_scored", sid, {
            "eventId": env["event_id"], "tenantId": env["tenant_id"],
            "studentId": sid, "score": value, "level": _level(value),
            "factors": factors, "modelVersion": MODEL_VERSION,
        })
        log.info("scored %s -> %s", sid, value)


def _level(value: float) -> str:
    return "critical" if value >= 80 else "high" if value >= 60 else "medium" if value >= 30 else "low"


class FeatureInput(BaseModel):
    attendance_pct: float = 0
    fee_delinquency_days: float = 0
    mark_trend_vs_batch: float = 0
    batch_rank: float = 0


@app.on_event("startup")
def startup():
    Base.metadata.create_all(EngineHolder.engine(), tables=[
        t for t in Base.metadata.sorted_tables if t.name in {"risk_scores", "processed_events"}
    ])
    load_model()
    threading.Thread(target=consume_forever, daemon=True).start()


@app.get("/health")
def health():
    return {"service": "risk-model", "model": MODEL_VERSION, "loaded": _model is not None}


@app.post("/predict")
def predict(features: FeatureInput):
    value, factors = score(features.model_dump())
    return {"score": value, "level": _level(value), "factors": factors, "model": MODEL_VERSION}


@app.post("/retrain")
def retrain():
    """Re-train from synthetic data plus teacher-recorded outcomes."""
    from train import main as train_main

    train_main()
    load_model()
    meta = json.loads((MODEL_DIR / "risk_model.meta.json").read_text())
    return {"retrained": True, "metadata": meta}
