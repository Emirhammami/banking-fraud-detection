"""
kafka_producer.py - Lit le CSV Bronze et envoie vers Kafka
"""
import csv
import json
import time
import os
import logging
from kafka import KafkaProducer
from kafka.errors import KafkaError

# Configuration du logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def create_producer(bootstrap_servers='kafka:9092', max_retries=5):
    """Crée un producteur Kafka avec retry logic"""
    for attempt in range(max_retries):
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                acks='all',
                retries=3,
                max_in_flight_requests_per_connection=1
            )
            logger.info(f"✅ Connected to Kafka broker: {bootstrap_servers}")
            return producer
        except KafkaError as e:
            logger.warning(f"⏳ Attempt {attempt + 1}/{max_retries} - Waiting for Kafka...")
            time.sleep(5)
    
    raise Exception("❌ Failed to connect to Kafka after multiple attempts")


def send_transactions_to_kafka(csv_path, topic, bootstrap_servers='kafka:9092', delay=0.5):
    """
    Lit le CSV Bronze et envoie chaque transaction vers Kafka
    
    Args:
        csv_path: Chemin vers le fichier CSV
        topic: Topic Kafka cible
        bootstrap_servers: Adresse du broker Kafka
        delay: Délai entre chaque message (simulation temps réel)
    """
    if not os.path.exists(csv_path):
        logger.error(f"❌ CSV file not found: {csv_path}")
        return
    
    producer = create_producer(bootstrap_servers)
    
    try:
        with open(csv_path, 'r', encoding='utf-8') as csvfile:
            reader = csv.DictReader(csvfile)
            
            total_sent = 0
            errors = 0
            
            logger.info(f"📤 Starting to stream transactions from {csv_path}")
            logger.info(f"📡 Target topic: {topic}")
            logger.info("=" * 60)
            
            for row in reader:
                try:
                    # Nettoyer et formater les données
                    transaction = {
                        'transaction_id': row.get('transaction_id', ''),
                        'customer_id': row.get('customer_id', ''),
                        'amount': float(row.get('amount', 0)),
                        'merchant': row.get('merchant', ''),
                        'merchant_category': row.get('merchant_category', ''),
                        'location': row.get('location', ''),
                        'latitude': float(row.get('latitude', 0)),
                        'longitude': float(row.get('longitude', 0)),
                        'timestamp': row.get('timestamp', ''),
                        'is_fraud': int(row.get('is_fraud', 0))
                    }
                    
                    # Envoyer vers Kafka
                    future = producer.send(topic, transaction)
                    future.get(timeout=10)  # Attendre la confirmation
                    
                    total_sent += 1
                    
                    if total_sent % 100 == 0:
                        logger.info(f"✅ Sent {total_sent} transactions...")
                    
                    # Simuler le délai temps réel
                    time.sleep(delay)
                    
                except Exception as e:
                    errors += 1
                    logger.error(f"❌ Error sending transaction: {e}")
                    if errors > 10:
                        logger.error("Too many errors, stopping producer")
                        break
            
            producer.flush()
            
            logger.info("=" * 60)
            logger.info(f"✅ Streaming completed!")
            logger.info(f"📊 Total transactions sent: {total_sent}")
            logger.info(f"❌ Errors: {errors}")
            
    except FileNotFoundError:
        logger.error(f"❌ File not found: {csv_path}")
    except Exception as e:
        logger.error(f"❌ Unexpected error: {e}")
    finally:
        producer.close()
        logger.info("🔌 Kafka producer closed")


if __name__ == "__main__":
    # Configuration
    CSV_PATH = os.getenv('CSV_PATH', '/bronze/transactions.csv')
    KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'creditcardTransaction')
    KAFKA_BROKER = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
    DELAY = float(os.getenv('PRODUCER_DELAY', '0.5'))
    
    logger.info("=" * 60)
    logger.info("KAFKA PRODUCER - BANKING FRAUD DETECTION")
    logger.info("=" * 60)
    logger.info(f"CSV Path: {CSV_PATH}")
    logger.info(f"Kafka Broker: {KAFKA_BROKER}")
    logger.info(f"Topic: {KAFKA_TOPIC}")
    logger.info(f"Delay: {DELAY}s per transaction")
    logger.info("=" * 60)
    
    # Lancer le streaming
    send_transactions_to_kafka(
        csv_path=CSV_PATH,
        topic=KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        delay=DELAY
    )