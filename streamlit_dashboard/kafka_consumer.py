"""
kafka_consumer.py - Fixed Kafka Consumer for Dashboard
"""
from kafka import KafkaConsumer
import json
import pandas as pd
import os
import logging

logger = logging.getLogger(__name__)


def consume_latest_transactions(
    topic='classifiedTransactions',
    bootstrap_servers=None,
    max_records=50,
    timeout_ms=5000
):
    """
    Consumes the latest transactions from Kafka
    
    Args:
        topic: Kafka topic name
        bootstrap_servers: Kafka broker address
        max_records: Maximum number of messages to retrieve
        timeout_ms: Consumer timeout in milliseconds
    
    Returns:
        pandas DataFrame with transactions
    """
    if not bootstrap_servers:
        bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:29092')
    
    logger.info(f"Attempting to consume from {bootstrap_servers}, topic: {topic}")
    
    try:
        # Create consumer with latest offset
        consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            auto_offset_reset='latest',  # Start from latest messages
            enable_auto_commit=False,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')) if m else None,
            consumer_timeout_ms=timeout_ms,
            max_poll_records=max_records,
            session_timeout_ms=10000,
            request_timeout_ms=12000
        )
        
        logger.info(f"✅ Connected to Kafka: {bootstrap_servers}")
        
        # Collect messages
        records = []
        
        for message in consumer:
            if message.value:
                records.append(message.value)
            
            if len(records) >= max_records:
                break
        
        consumer.close()
        
        if records:
            df = pd.DataFrame(records)
            logger.info(f"✅ Consumed {len(df)} transactions from Kafka")
            return df
        else:
            logger.warning("No messages consumed from Kafka")
            return pd.DataFrame()
    
    except Exception as e:
        logger.error(f"❌ Error consuming from Kafka: {e}")
        return pd.DataFrame()


def get_kafka_consumer(topic, bootstrap_servers='localhost:29092'):
    """
    Creates a persistent Kafka consumer (for session state)
    
    Args:
        topic: Kafka topic to subscribe to
        bootstrap_servers: Kafka broker address
    
    Returns:
        KafkaConsumer instance
    """
    try:
        consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            auto_offset_reset='latest',
            enable_auto_commit=False,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')) if m else None,
            consumer_timeout_ms=2000,
            session_timeout_ms=10000,
            request_timeout_ms=12000
        )
        
        logger.info(f"✅ Persistent consumer created for topic: {topic}")
        return consumer
    
    except Exception as e:
        logger.error(f"❌ Failed to create consumer: {e}")
        return None


def poll_transactions(consumer, max_records=50, timeout_ms=2000):
    """
    Polls messages from an existing consumer
    
    Args:
        consumer: KafkaConsumer instance
        max_records: Max messages to retrieve
        timeout_ms: Poll timeout
    
    Returns:
        pandas DataFrame
    """
    if not consumer:
        return pd.DataFrame()
    
    try:
        records = []
        
        # Poll for messages
        messages = consumer.poll(timeout_ms=timeout_ms, max_records=max_records)
        
        for topic_partition, msgs in messages.items():
            for message in msgs:
                if message.value:
                    records.append(message.value)
        
        if records:
            df = pd.DataFrame(records)
            logger.info(f"Polled {len(df)} transactions")
            return df
        else:
            return pd.DataFrame()
    
    except Exception as e:
        logger.error(f"Error polling Kafka: {e}")
        return pd.DataFrame()