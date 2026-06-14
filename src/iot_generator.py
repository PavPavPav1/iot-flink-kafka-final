import json
import logging
import random
import time
from datetime import datetime, timezone
from typing import Any

from src.settings import GeneratorSettings


LOGGER = logging.getLogger(__name__)
DEVICE_TYPE_IDS = (1, 2, 3, 4)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def build_iot_message(
    rng: random.Random | None = None,
    event_time: str | None = None,
) -> dict[str, Any]:
    """Create one realistic but intentionally simple IoT measurement."""
    source = rng or random
    return {
        "device_type_id": source.choice(DEVICE_TYPE_IDS),
        "event_time": event_time or utc_now_iso(),
        "temperature": round(source.uniform(-25.0, 42.0), 2),
        "humidity": round(source.uniform(15.0, 98.0), 2),
    }


def create_producer(settings: GeneratorSettings):
    from kafka import KafkaProducer

    return KafkaProducer(
        bootstrap_servers=settings.bootstrap_servers,
        value_serializer=lambda message: json.dumps(message, ensure_ascii=False).encode("utf-8"),
        acks="all",
        retries=5,
    )


def run_forever(settings: GeneratorSettings) -> None:
    producer = create_producer(settings)
    LOGGER.info("Sending IoT messages to Kafka topic %s", settings.topic)
    try:
        while True:
            message = build_iot_message()
            producer.send(settings.topic, value=message).get(timeout=10)
            LOGGER.info("sent %s", json.dumps(message, ensure_ascii=False))
            time.sleep(settings.interval_seconds)
    except KeyboardInterrupt:
        LOGGER.info("generator stopped by user")
    finally:
        producer.flush(timeout=10)
        producer.close(timeout=10)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run_forever(GeneratorSettings.from_env())


if __name__ == "__main__":
    main()

