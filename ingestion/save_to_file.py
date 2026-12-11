import json
from kafka import KafkaConsumer

consumer = KafkaConsumer(
    "wikipedia-events",
    bootstrap_servers="localhost:29092",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda x: json.loads(x.decode("utf-8"))
)

output = open("data/wikipedia_events.jsonl", "a", encoding="utf-8")

print("Saving Kafka events to data/wikipedia_events.jsonl...")

try:
    for message in consumer:
        output.write(json.dumps(message.value) + "\n")
        output.flush()
        print("Saved:", message.value.get("title"))
except KeyboardInterrupt:
    print("Stopping...")
finally:
    output.close()
    consumer.close()
