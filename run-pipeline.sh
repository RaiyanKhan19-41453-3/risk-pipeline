#!/usr/bin/env bash
# Starts the shared network, the platform and the whole risk pipeline, then verifies the flow.
set -euo pipefail
ROOT=/home/shoue

docker network inspect risk-net >/dev/null 2>&1 || docker network create risk-net
(cd "$ROOT/coaching-platform" && docker compose up -d --build)
(cd "$ROOT/risk-pipeline" && docker compose up -d --build)
for i in $(seq 1 60); do
  curl -fsS http://localhost:18081/health/ready >/dev/null 2>&1 && \
  curl -fsS http://localhost:8002/health >/dev/null 2>&1 && \
  curl -fsS http://localhost:8004/health >/dev/null 2>&1 && break
  sleep 2
done
echo "Verifying pipeline..."
docker run --rm --network risk-net -e PIPELINE_API_KEY="${PIPELINE_API_KEY:-}" \
  -v "$ROOT/risk-pipeline":/work -w /work \
  python:3.12-slim python tests/verify_pipeline.py
