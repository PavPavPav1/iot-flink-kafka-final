from datetime import datetime, timezone
import random

from src.iot_generator import build_iot_message


def test_generator_message_has_required_fields():
    message = build_iot_message(
        rng=random.Random(7),
        event_time=datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z"),
    )

    assert set(message) == {"device_type_id", "event_time", "temperature", "humidity"}
    assert 1 <= message["device_type_id"] <= 4
    assert message["event_time"].endswith("Z")
    assert -25.0 <= message["temperature"] <= 42.0
    assert 15.0 <= message["humidity"] <= 98.0

