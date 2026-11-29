#!/bin/bash
set -euo pipefail
for topic in attendance.recorded invoice.paid invoice.overdue result.published student.features_ready student.risk_scored pipeline.dlq; do
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
    --create --if-not-exists --topic "$topic" --partitions 1 --replication-factor 1
done
/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
