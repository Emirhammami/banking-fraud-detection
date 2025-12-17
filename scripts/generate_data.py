# scripts/generate_data.py

from kafka import KafkaProducer
import json
import random
import time
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda x: json.dumps(x).encode("utf-8")
)

TOPIC = "creditcardTransaction"


def generate_transaction():
    return {
        "transaction_id": random.randint(100000, 999999),
        "customer_id": random.randint(1, 1000),
        "amount": round(random.uniform(10, 20000), 2),
        "merchant": random.choice(["Amazon", "Netflix", "Carrefour", "Apple"]),
        "timestamp": datetime.utcnow().isoformat()
    }


if __name__ == "__main__":
    while True:
        tx = generate_transaction()
        producer.send(TOPIC, tx)
        print("Sent:", tx)
        time.sleep(1)
