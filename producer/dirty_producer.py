from kafka import KafkaProducer
import json
import time
import random
from datetime import datetime
import uuid
import faker

fake = faker.Faker()

producer = KafkaProducer(
    bootstrap_servers="localhost:19092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

def generate_dirty_event():
    return {
        "event_id": str(uuid.uuid4()),
        "entity_id": random.choice(["sensor_01", "sensor_02", " SENSOR_02 ", None]),
        "timestamp": fake.iso8601(),  # puede venir con formatos raros
        "value": random.choice([42, "42", "0042", -9999, None, "N/A"]),
    }

def generate_dirty_metadata():
    return {
        "entity_id": random.choice(["sensor_01", "sensor_02", " SENSOR_02 ", None]),
        "category": random.choice(["MOBILE", "mobile", " edge ", None]),
        "geo": random.choice(["MX-YUC", "mx-yuc", "??", None]),
        "platform": random.choice(["android", "Android", "ios ", None]),
    }

def generate_dirty_reference():
    return {
        "entity_id": random.choice(["sensor_01", "sensor_02", None]),
        "baseline_mean": random.choice([50, "50", "N/A", None]),
        "baseline_std": random.choice([5.4, "5.4", None]),
        "label": random.choice(["OK", "warning", " ALERT ", None]),
        "updated_at": fake.iso8601(),
    }

def send_loop():
    while True:
        producer.send("dirty_events", generate_dirty_event())
        producer.send("dirty_metadata", generate_dirty_metadata())
        producer.send("dirty_reference", generate_dirty_reference())
        print("[producer] sent batch")
        time.sleep(2)

if __name__ == "__main__":
    send_loop()
