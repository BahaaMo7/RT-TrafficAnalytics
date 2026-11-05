import json
from kafka import KafkaProducer, KafkaConsumer

#the producer 
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

producer.send("traffic-events", {"test": "hello kafka"})
producer.flush()
producer.close()
print("Message sent!")

#the consumer
consumer = KafkaConsumer(
    "traffic-events",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    consumer_timeout_ms=5000,
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

for message in consumer:
    print("Received:", message.value)

consumer.close()
print("Done.")