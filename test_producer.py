"""Envoie de faux messages dans Kafka (pip install kafka-python)."""
import json
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

producer = KafkaProducer(bootstrap_servers="localhost:9092",
                         value_serializer=lambda m: json.dumps(m).encode())
TEXTS = ["Learning #spark streaming", "Kafka with Podman is great #kafka",
         "New Python release #python"]

while True:
    producer.send("social-posts", {
        "source": random.choice(["bluesky", "mastodon", "hackernews"]),
        "text": random.choice(TEXTS),
        "created_at": datetime.now(timezone.utc).isoformat()})
    time.sleep(1)
