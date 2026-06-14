#!/usr/bin/env bash
set -euo pipefail

docker exec final-iot-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:19092 \
  --create --if-not-exists \
  --topic "${IOT_EVENTS_TOPIC:-iot.device.events}" \
  --partitions 1 --replication-factor 1

docker exec final-iot-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:19092 \
  --create --if-not-exists \
  --topic "${IOT_METRICS_TOPIC:-iot.device.minute_metrics}" \
  --partitions 1 --replication-factor 1

