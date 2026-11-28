import json
from kafka import KafkaConsumer

consumer = KafkaConsumer(
    "traffic-events",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print("Waiting for messages... Press Ctrl+C to stop.")

try:
    for message in consumer:
        print(message.value)

except KeyboardInterrupt:
    print("\nStopping consumer...")

finally:
    consumer.close()
    print("Consumer stopped successfully.")