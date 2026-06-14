#!/usr/bin/env bash
set -euo pipefail

docker exec final-iot-flink-jobmanager flink run -py /opt/iot-project/src/flink_job.py

