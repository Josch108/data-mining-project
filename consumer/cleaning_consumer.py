from utils.kafka_utils import build_consumer
from utils.mongo_utils import get_mongo
from utils.quality_checks import (
    normalize_timestamp,
    coerce_numeric,
    normalize_string_field,
    is_plausible_value,
)

TOPICS = ["dirty_events", "dirty_metadata", "dirty_reference"]
seen_event_ids = set()

def process_event(msg):
    clean_doc = {
        "event_id": msg.get("event_id"),
        "entity_id": normalize_string_field(msg.get("entity_id")),
        "timestamp": normalize_timestamp(msg.get("timestamp")),
        "value": coerce_numeric(msg.get("value")),
    }
    if clean_doc["value"] is not None and not is_plausible_value(clean_doc["value"]):
        clean_doc["value"] = None
    clean_doc["status"] = (
        "ok" if clean_doc["timestamp"] and clean_doc["value"] is not None else "invalid"
    )
    return clean_doc

def process_metadata(msg):
    clean_doc = {
        "entity_id": normalize_string_field(msg.get("entity_id")),
        "category": normalize_string_field(msg.get("category")),
        "geo": normalize_string_field(msg.get("geo")),
        "platform": normalize_string_field(msg.get("platform")),
    }
    clean_doc["status"] = "ok" if clean_doc["entity_id"] else "invalid"
    return clean_doc

def process_reference(msg):
    clean_doc = {
        "entity_id": normalize_string_field(msg.get("entity_id")),
        "baseline_mean": coerce_numeric(msg.get("baseline_mean")),
        "baseline_std": coerce_numeric(msg.get("baseline_std")),
        "label": normalize_string_field(msg.get("label")),
        "updated_at": normalize_timestamp(msg.get("updated_at")),
    }
    clean_doc["status"] = (
        "ok"
        if clean_doc["entity_id"] and clean_doc["baseline_mean"] is not None
        else "invalid"
    )
    return clean_doc

def consume_topic(topic_name, db):
    consumer = build_consumer(topic_name, group_id=f"cleaning_group_{topic_name}")
    print(f"[consumer] Listening to {topic_name}...")

    for message in consumer:
        msg = message.value
        print(f"[consumer] RAW from {topic_name}:", msg)  # <--- NUEVO PRINT

        # guardamos crudo en mongo
        db.raw_dirty.insert_one({"topic": topic_name, **msg})

        if topic_name == "dirty_events":
            cleaned = process_event(msg)
            if cleaned["event_id"] in seen_event_ids:
                continue
            seen_event_ids.add(cleaned["event_id"])
            db["cleaned.events"].insert_one(cleaned)

        elif topic_name == "dirty_metadata":
            cleaned = process_metadata(msg)
            db["cleaned.metadata"].insert_one(cleaned)

        elif topic_name == "dirty_reference":
            cleaned = process_reference(msg)
            db["cleaned.reference"].insert_one(cleaned)

        print(f"[cleaning_consumer] {topic_name}: {cleaned}")


def main():
    db = get_mongo()
    for topic in TOPICS:
        consume_topic(topic, db)

if __name__ == "__main__":
    main()
