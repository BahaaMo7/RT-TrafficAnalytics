import json
from kafka import KafkaProducer


class TrafficKafkaProducer:

    def __init__(self, bootstrap_servers="localhost:9092", topic="traffic-events"):
        self.topic = topic
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )

    def send_events(self, events):
        for event in events:
            self.producer.send(self.topic, value=event)
        self.producer.flush()

    def close(self):
        self.producer.close()