"""
Test helper for Task 6.

  python inject_test_events.py alert   -> sends a FAKE alert straight to topic 'traffic-alerts'
                                          (tests: Kafka -> alert_consumer -> Discord)
  python inject_test_events.py speed   -> sends 1 event with speed 170 to 'traffic-events'
                                          (tests the real path: Spark -> alert -> Discord, ~30-60 sec)
  python inject_test_events.py stand   -> sends 1 truck with speed 2 (NEAR_STANDSTILL)
"""

import json
import sys
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer

BOOTSTRAP = "localhost:9092"


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def event(speed, vehicle_type="Car", road="Road_A"):
    return {
        "event_id": str(uuid.uuid4()),
        "timestamp": now_iso(),
        "road": road,
        "vehicle_id": "TEST_001",
        "vehicle_type": vehicle_type,
        "speed": float(speed),
    }


def main():
    if len(sys.argv) != 2 or sys.argv[1] not in ("alert", "speed", "stand"):
        print(__doc__)
        return

    mode = sys.argv[1]
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    if mode == "alert":
        topic = "traffic-alerts"
        msg = {
            "alert_type": "CONGESTION",
            "severity": "HIGH",
            "road": "Road_C",
            "vehicle_count": 14,
            "avg_speed": 18.2,
            "window_start": now_iso(),
            "window_end": now_iso(),
            "detected_at": now_iso(),
        }
    elif mode == "speed":
        topic = "traffic-events"
        msg = event(170, "Car", "Road_A")
    else:
        topic = "traffic-events"
        msg = event(2, "Truck", "Road_B")

    producer.send(topic, value=msg)
    producer.flush()
    producer.close()
    print(f"Sent to '{topic}': {msg}")


if __name__ == "__main__":
    main()
