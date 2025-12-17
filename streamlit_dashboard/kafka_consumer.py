# streamlit_dashboard/kafka_consumer.py

from kafka import KafkaConsumer
import json
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def create_consumer(
    topic: str,
    bootstrap_servers: str = "localhost:9092",
    group_id: str = "streamlit-dashboard"
):
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        group_id=group_id,
        value_deserializer=lambda x: json.loads(x.decode("utf-8"))
    )
    logger.info(f"Kafka consumer connected to topic: {topic}")
    return consumer


def poll_messages(consumer, max_records=10):
    messages = []
    records = consumer.poll(timeout_ms=1000, max_records=max_records)

    for _, batch in records.items():
        for record in batch:
            messages.append(record.value)

    return messages
