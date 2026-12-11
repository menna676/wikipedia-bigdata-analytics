import requests
import json
import time

from kafka import KafkaProducer

KAFKA_SERVER = "localhost:29092"
TOPIC = "wikipedia-events"

URL = "https://stream.wikimedia.org/v2/stream/recentchange"

HEADERS = {
    "User-Agent": "WikipediaBigDataAnalytics/1.0"
}

producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

print("Wikipedia Live Events Producer Started!")

retry_delay = 5
max_retry_delay = 60

try:
    while True:
        try:
            print("Connecting to Wikipedia Live Events...")

            with requests.get(
                URL,
                headers=HEADERS,
                stream=True,
                timeout=(15, None)
            ) as response:

                response.raise_for_status()

                print("Connected successfully!")

                retry_delay = 5

                for line in response.iter_lines():
                    if line and line.startswith(b"data:"):
                        try:
                            event = json.loads(
                                line[5:].decode("utf-8")
                            )

                            producer.send(TOPIC, event)

                            print(
                                f"Sent: {event.get('title')} | "
                                f"Wiki: {event.get('wiki')} | "
                                f"User: {event.get('user')}"
                            )

                        except json.JSONDecodeError:
                            continue

            print("Wikipedia stream disconnected.")

        except requests.exceptions.RequestException as e:
            print(f"Connection error: {e}")

        except Exception as e:
            print(f"Unexpected error: {e}")

        print(f"Reconnecting in {retry_delay} seconds...")
        time.sleep(retry_delay)

        retry_delay = min(retry_delay * 2, max_retry_delay)

except KeyboardInterrupt:
    print("\nStopping producer...")

finally:
    producer.flush()
    producer.close()
    print("Producer stopped.")
