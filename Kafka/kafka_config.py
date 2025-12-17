"""
kafka_config.py - Configuration Kafka avec fallback
"""
import logging
import os

logger = logging.getLogger(__name__)


class KafkaConfig:
    """Gestionnaire de configuration Kafka"""
    
    kafka_params = {}
    
    @classmethod
    def load(cls):
        """Charge la configuration depuis les variables d'environnement"""
        logger.info("Loading Kafka configuration...")
        
        cls.kafka_params = {
            "topic": os.getenv("KAFKA_TOPIC", "creditcardTransaction"),
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            "group.id": os.getenv("KAFKA_GROUP_ID", "fraud-detection-group"),
            "auto.offset.reset": os.getenv("KAFKA_AUTO_OFFSET_RESET", "earliest"),
            "enable.auto.commit": os.getenv("KAFKA_ENABLE_AUTO_COMMIT", "false").lower() == "true"
        }
        
        logger.info(f"Kafka configured with broker: {cls.kafka_params['bootstrap.servers']}")
        logger.info(f"Topic: {cls.kafka_params['topic']}")
        
        return cls.kafka_params
    
    @classmethod
    def default_setting(cls):
        """Configuration par défaut (fallback)"""
        cls.kafka_params = {
            "topic": "creditcardTransaction",
            "enable.auto.commit": False,
            "group.id": "fraud-detection-group",
            "bootstrap.servers": "localhost:9092",
            "auto.offset.reset": "earliest",
        }
        return cls.kafka_params
    
    @classmethod
    def get_producer_config(cls):
        """Configuration pour le producteur Kafka"""
        return {
            'bootstrap_servers': cls.kafka_params.get('bootstrap.servers', 'kafka:9092'),
            'acks': 'all',
            'retries': 3,
            'max_in_flight_requests_per_connection': 1
        }