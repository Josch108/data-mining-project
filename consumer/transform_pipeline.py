from utils.kafka_utils import build_consumer
from utils.mongo_utils import get_mongo
from utils.quality_checks import (
    normalize_timestamp,
    coerce_numeric,
    normalize_string_field,
    is_plausible_value,
)

# This script:
# 1. reads raw dirty messages from Kafka (dirty_events for now)
# 2. writes raw into raw_dirty collection
# 3. cleans and writes cleaned version into cleaned.events
# 4. handles dedupe by event_id

seen_event_ids = set()  # simple in-memory dedupe for now

def process_event(msg, db):
    raw_doc = dict(msg)

    # --- store raw dirty ---
    db.raw_dirty.insert_one({"topic": "dirty_events", **raw_doc})

    # --- clean step ---
    clean_doc = {}
    clean_doc["event_id"] = raw_doc.get("event_id")
    clean_doc["entity_id"] = normalize_string_field(raw_doc.get("entity_id"))
    clean_doc["timestamp"] = normalize_timestamp(raw_doc.get("timestamp"))

    numeric_value = coerce_numeric(raw_doc.get("value"))
    if not is_plausible_value(numeric_value):
        numeric_value = None
    clean_doc["value"] = numeric_value

    # imputation rule example:
    # if timestamp is missing, drop row completely (you could also flag instead)
    if clean_doc["timestamp"] is None:
        clean_doc["status"] = "dropped_missing_timestamp"
        return None, clean_doc

    # range validation already done in is_plausible_value
    if clean_doc["value"] is None:
        clean_doc["status"] = "imputed_or_invalid_value"
    else:
        clean_doc["status"] = "ok"

    return clean_doc["event_id"], clean_doc

def main():
    consumer = build_consumer("dirty_events")
    db = get_mongo()

    for message in consumer:
        payload = message.value

        event_id, cleaned = process_event(payload, db)

        # skip rows without timestamp
        if cleaned["status"] == "dropped_missing_timestamp":
            continue

        # dedupe based on event_id
        if event_id in seen_event_ids:
            continue
        seen_event_ids.add(event_id)

        db["cleaned.events"].insert_one(cleaned)
        print("[cleaning_consumer] stored cleaned record:", cleaned)

if __name__ == "__main__":
    main()
