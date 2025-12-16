# producer_confluent.py
import json
import random
import time
from datetime import datetime, timezone
from confluent_kafka import Producer

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "rides.events"

conf = {
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    # optional delivery report configs
    "client.id": "ride-producer-1",
}

producer = Producer(conf)

DRIVERS = [f"driver_{i}" for i in range(1, 101)]

def generate_event(driver_id):
    return {
        "driver_id": driver_id,
        "event_type": "location_update",
        "latitude": 12.97 + random.uniform(-0.01, 0.01),
        "longitude": 77.59 + random.uniform(-0.01, 0.01),
        "speed": round(random.uniform(0, 60), 1),
        "timestamp": datetime.now(timezone.utc).isoformat()
    }

def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed for {msg.key()}: {err}")
    # else: success (we keep it quiet to reduce noise)

print("Starting confluent-kafka producer... (CTRL+C to stop)")
try:
    while True:
        for d in DRIVERS:
            ev = generate_event(d)
            # use driver_id as key so messages for a driver land on same partition
            producer.produce(TOPIC, key=d, value=json.dumps(ev), callback=delivery_report)
        producer.flush(timeout=5.0)
        time.sleep(1)
except KeyboardInterrupt:
    print("Producer stopped by user")
except Exception as e:
    print("Producer error:", e)
finally:
    try:
        producer.flush()
    except:
        pass
