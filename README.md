# Risk pipeline

A Kafka-based analytics pipeline that turns coaching-platform events into per-student risk scores,
teacher digests, trend dashboards and retraining data.

```
coaching platform  ──(transactional outbox → Kafka)──►  feature-pipeline
       attendance.recorded · invoice.paid · invoice.overdue · result.published
                                                              │ student.features_ready
                                                              ▼
                                                         risk-model (XGBoost)
                                                              │ student.risk_scored [key: student_id]
                               ┌──────────────────────────────┼──────────────────────────────┐
                               ▼                              ▼                              ▼
                     notification-svc                   report-svc                     feedback store
                  monthly teacher digest          risk trend dashboards      interventions + outcomes → retraining
```

## Services

| Service | Port | Responsibility |
| --- | --- | --- |
| `kafka` | 29092 | Single-node KRaft broker, shared with the coaching platform over `risk-net` |
| `pipelinedb` | 15434 | Postgres for facts, feature rows, scores, digests and feedback |
| `feature-pipeline` | — | Consumes platform events, maintains `student_features`, emits `student.features_ready` |
| `risk-model` | 8002 | XGBoost classifier; scores features, emits `student.risk_scored` |
| `notification-svc` | 8003 | Aggregates high-risk students into a monthly teacher digest |
| `report-svc` | 8004 | JSON APIs and a small dashboard at `/` |
| `feedback-svc` | 8005 | Teacher interventions, outcomes and training-data export |

## Screenshot

| Risk trends dashboard (`report-svc`, `http://localhost:8004/`) |
| --- |
| ![Risk trends dashboard](docs/screenshots/risk-dashboard.png) |

## Features and model

The feature row contains four signals: **attendance %**, **fee delinquency days**, **mark trend vs
batch average** and **batch rank** (1 = top). Facts are rebuilt from every event, so late or
out-of-order events recompute consistently.

The model is a reproducible XGBoost binary classifier trained at image build time on 5,000
synthetic rows (`risk-model/train.py`, seed `20261129`). `POST /risk-model/retrain` re-trains with
teacher-recorded outcomes from the feedback store and reports holdout AUC. If no model file is
present, the service falls back to the same transparent logistic formula used to generate labels.

## Quick start

The platform API must be attached to the shared Docker network. Its compose file already declares
`risk-net` and sets `Kafka__Brokers`; create the network once before starting either stack:

```bash
docker network create risk-net
cd /home/shoue/coaching-platform && docker compose up -d --build
cd /home/shoue/risk-pipeline && docker compose up -d --build
```

Verify the whole flow (generates real attendance, overdue and result events through the platform
API, then checks features, scores, digest, dashboards and feedback):

```bash
docker run --rm --network risk-net -v "$PWD":/work -w /work \
  python:3.12-slim python tests/verify_pipeline.py
```

Open the dashboard at <http://localhost:8004/>.

## Topics

| Topic | Producer | Consumer | Key |
| --- | --- | --- | --- |
| `attendance.recorded` | coaching platform | feature-pipeline | tenant |
| `invoice.paid` | coaching platform | feature-pipeline | tenant |
| `invoice.overdue` | coaching platform | feature-pipeline | tenant |
| `result.published` | coaching platform | feature-pipeline | tenant |
| `student.features_ready` | feature-pipeline | risk-model | student id |
| `student.risk_scored` | risk-model | notification-svc | student id |

Every consumer records the producer's stable **event id** in `processed_event_ids`, so restarts and
replays do not double-apply effects (Kafka offsets are deliberately not used as a dedupe key — they
are reused when a dev broker is recreated). Malformed messages are dead-lettered to `pipeline.dlq`
instead of killing a consumer, and downstream Kafka events are written to `outbox_events` in the
same transaction as the database effect before a relay publishes them. The platform's outbox
message id becomes the producer event id, which feeds the existing inbox on webhook consumers.

## Useful endpoints

```bash
curl http://localhost:8002/health
curl -X POST http://localhost:8002/predict -H 'Content-Type: application/json' \
  -d '{"attendance_pct":30,"fee_delinquency_days":60,"mark_trend_vs_batch":-15,"batch_rank":0.9}'
curl http://localhost:8003/digests
curl http://localhost:8004/risk/summary
curl http://localhost:8005/training-data
```

## Configuration

See `.env.example`. `PIPELINE_API_KEY` protects all data endpoints (health and the static dashboard
stay public); `DIGEST_WEBHOOK` plus `DIGEST_WEBHOOK_KEY` optionally forwards an HMAC-signed monthly
digest to another service. Kafka and Postgres are bound to localhost; topics are created explicitly
by `kafka-init` with auto-create disabled. Each consumer exposes a heartbeat in `/health`, so a dead
consumer is detected by the Docker healthcheck.

## Stopping

```bash
cd /home/shoue/risk-pipeline && docker compose down
```
