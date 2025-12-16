import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

DRIVERS = [f"driver_{i}" for i in range(1, 101)]

def generate_event(driver_id):
    return {
        "driver_id": driver_id,
        "event_type": "location_update",
        "latitude": 12.97 + random.uniform(-0.01, 0.01),
        "longitude": 77.59 + random.uniform(-0.01, 0.01),
        "speed": random.randint(0, 60),
        "timestamp": datetime.now(timezone.utc).isoformat()
    }

print("Sending driver events to Kafka...")

while True:
    for d in DRIVERS:
        event = generate_event(d)
        producer.send("rides.events", value=event)
    producer.flush()
    time.sleep(1)
