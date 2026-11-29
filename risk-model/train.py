"""Trains the XGBoost dropout/failure classifier and writes model + metadata to disk."""
import json
import os
from pathlib import Path

import numpy as np
import xgboost as xgb

FEATURES = ["attendance_pct", "fee_delinquency_days", "mark_trend_vs_batch", "batch_rank"]
MODEL_DIR = Path(os.getenv("MODEL_DIR", "/app/model"))
MODEL_PATH = MODEL_DIR / "risk_model.json"
META_PATH = MODEL_DIR / "risk_model.meta.json"
SEED = 20261129


def synthetic(n: int = 5000, seed: int = SEED):
    rng = np.random.default_rng(seed)
    attendance = rng.uniform(35, 100, n)
    delinquency = rng.exponential(12, n).clip(0, 90)
    trend = rng.normal(0, 12, n).clip(-40, 40)
    rank = rng.uniform(0.05, 1, n)

    # Latent risk: low attendance and unpaid fees hurt most; being below the batch
    # average and ranking poorly add a smaller amount. Noise keeps the task realistic.
    logit = (
        -1.8
        + 3.0 * (100 - attendance) / 100
        + 1.8 * delinquency / 90
        + 0.6 * (-trend) / 40
        - 0.3 * rank
        + rng.normal(0, 0.35, n)
    )
    prob = 1 / (1 + np.exp(-logit))
    labels = rng.binomial(1, prob)
    X = np.column_stack([attendance, delinquency, trend, rank])
    return X, labels


def feedback_rows():
    if os.getenv("SKIP_FEEDBACK") == "1":
        return np.empty((0, 4)), np.empty(0, dtype=int)
    """Append real labelled outcomes recorded by teachers, when available."""
    try:
        from common.db import EngineHolder, Outcome

        from common.db import StudentFeature

        with EngineHolder.session() as db:
            rows = (db.query(Outcome, StudentFeature)
                    .join(StudentFeature, (Outcome.tenant_id == StudentFeature.tenant_id) &
                          (Outcome.student_id == StudentFeature.student_id))
                    .order_by(Outcome.recorded_at.desc()).limit(20000).all())
        data, labels = [], []
        for row, f in rows:
            data.append([f.attendance_pct, f.fee_delinquency_days,
                         f.mark_trend_vs_batch, f.batch_rank])
            labels.append(1 if (row.dropped or not row.passed) else 0)
        return np.asarray(data, dtype=float), np.asarray(labels, dtype=int)
    except Exception as exc:  # feedback store optional
        print(f"feedback rows unavailable: {exc}")
        return np.empty((0, 4)), np.empty(0, dtype=int)


def main():
    X, y = synthetic()
    Xf, yf = feedback_rows()
    if len(yf):
        X = np.vstack([X, Xf])
        y = np.concatenate([y, yf])

    order = np.random.default_rng(SEED).permutation(len(y))
    split = int(len(y) * 0.85)
    train, test = order[:split], order[split:]

    model = xgb.XGBClassifier(
        n_estimators=180,
        max_depth=4,
        learning_rate=0.08,
        subsample=0.9,
        colsample_bytree=0.9,
        min_child_weight=3,
        reg_lambda=1.5,
        objective="binary:logistic",
        eval_metric="logloss",
        random_state=SEED,
        n_jobs=2,
    )
    model.fit(X[train], y[train])
    prob = model.predict_proba(X[test])[:, 1]
    auc = float((_auc(y[test], prob)))
    MODEL_DIR.mkdir(parents=True, exist_ok=True)
    tmp_model = MODEL_PATH.with_name("risk_model.tmp.json")
    tmp_meta = MODEL_PATH.with_name("risk_model.meta.tmp.json")
    model.save_model(str(tmp_model))
    tmp_meta.write_text(json.dumps({
        "features": FEATURES,
        "rows": int(len(y)),
        "feedback_rows": int(len(yf)),
        "holdout_auc": round(auc, 4),
        "seed": SEED,
    }, indent=2))
    os.replace(tmp_model, MODEL_PATH)
    os.replace(tmp_meta, META_PATH)
    print(f"trained on {len(y)} rows (feedback={len(yf)}), holdout AUC={auc:.3f}")


def _auc(y_true, y_score) -> float:
    order = np.argsort(y_score)
    ranks = np.empty_like(order)
    ranks[order] = np.arange(1, len(y_score) + 1)
    positives = y_true == 1
    n_pos, n_neg = int(positives.sum()), int((~positives).sum())
    if not n_pos or not n_neg:
        return 0.5
    return float((ranks[positives].sum() - n_pos * (n_pos + 1) / 2) / (n_pos * n_neg))


if __name__ == "__main__":
    main()
