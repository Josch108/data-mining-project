from kafka import KafkaConsumer
import json

def build_consumer(topic_name, group_id):
    return KafkaConsumer(
        topic_name,
        bootstrap_servers="localhost:19092",
        group_id=group_id,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest",   # <- MUY IMPORTANTE
        enable_auto_commit=True,
    )
