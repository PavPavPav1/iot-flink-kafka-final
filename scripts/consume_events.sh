#!/usr/bin/env bash
set -euo pipefail

docker exec -it final-iot-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:19092 \
  --topic "${IOT_EVENTS_TOPIC:-iot.device.events}" \
  --from-beginning

