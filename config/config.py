"""
config.py - Configuration centralisée pour tout le projet
"""
import os


class Config:
    """Configuration générale du projet"""
    
    # Kafka Configuration
    KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
    KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'creditcardTransaction')
    KAFKA_CLASSIFIED_TOPIC = os.getenv('KAFKA_CLASSIFIED_TOPIC', 'classifiedTransactions')
    KAFKA_GROUP_ID = os.getenv('KAFKA_GROUP_ID', 'fraud-detection-group')
    KAFKA_AUTO_OFFSET_RESET = os.getenv('KAFKA_AUTO_OFFSET_RESET', 'earliest')
    
    # HBase Configuration
    HBASE_HOST = os.getenv('HBASE_HOST', 'hbase')
    HBASE_THRIFT_PORT = int(os.getenv('HBASE_THRIFT_PORT', '9090'))
    HBASE_NAMESPACE = os.getenv('HBASE_NAMESPACE', 'default')
    
    # HBase Tables
    HBASE_FRAUD_TABLE = 'fraud_transaction'
    HBASE_NON_FRAUD_TABLE = 'non_fraud_transaction'
    HBASE_KAFKA_OFFSET_TABLE = 'kafka_offset'
    HBASE_CUSTOMER_TABLE = 'customer'
    
    # Spark Configuration
    SPARK_MASTER_URL = os.getenv('SPARK_MASTER_URL', 'spark://spark-master:7077')
    SPARK_APP_NAME = os.getenv('SPARK_APP_NAME', 'FraudDetectionStreaming')
    SPARK_BATCH_INTERVAL = int(os.getenv('SPARK_BATCH_INTERVAL', '10'))  # secondes
    
    # ML Model Paths
    MODEL_BASE_PATH = os.getenv('MODEL_BASE_PATH', '/models')
    PREPROCESSING_MODEL_PATH = os.path.join(MODEL_BASE_PATH, 'preprocessing_pipeline')
    FRAUD_MODEL_PATH = os.path.join(MODEL_BASE_PATH, 'random_forest_model')
    
    # Data Paths
    BRONZE_PATH = os.getenv('BRONZE_PATH', '/bronze')
    SILVER_PATH = os.getenv('SILVER_PATH', '/data/silver')
    GOLD_PATH = os.getenv('GOLD_PATH', '/data/gold')
    
    # Fraud Detection Thresholds
    FRAUD_PROBABILITY_THRESHOLD = float(os.getenv('FRAUD_PROB_THRESHOLD', '0.5'))
    HIGH_AMOUNT_THRESHOLD = float(os.getenv('HIGH_AMOUNT_THRESHOLD', '5000'))
    
    @classmethod
    def get_kafka_params(cls):
        """Retourne les paramètres Kafka formatés"""
        return {
            'bootstrap.servers': cls.KAFKA_BOOTSTRAP_SERVERS,
            'group.id': cls.KAFKA_GROUP_ID,
            'auto.offset.reset': cls.KAFKA_AUTO_OFFSET_RESET,
            'enable.auto.commit': False
        }
    
    @classmethod
    def print_config(cls):
        """Affiche la configuration pour debug"""
        print("=" * 60)
        print("FRAUD DETECTION SYSTEM - CONFIGURATION")
        print("=" * 60)
        print(f"Kafka Broker: {cls.KAFKA_BOOTSTRAP_SERVERS}")
        print(f"Kafka Topic: {cls.KAFKA_TOPIC}")
        print(f"HBase Host: {cls.HBASE_HOST}:{cls.HBASE_THRIFT_PORT}")
        print(f"Spark Master: {cls.SPARK_MASTER_URL}")
        print(f"Fraud Threshold: {cls.FRAUD_PROBABILITY_THRESHOLD}")
        print("=" * 60)


class HBaseConfig:
    """Configuration spécifique HBase"""
    host = Config.HBASE_HOST
    port = Config.HBASE_THRIFT_PORT
    keyspace = Config.HBASE_NAMESPACE
    
    # Tables
    fraudTable = Config.HBASE_FRAUD_TABLE
    nonFraudTable = Config.HBASE_NON_FRAUD_TABLE
    kafkaOffsetTable = Config.HBASE_KAFKA_OFFSET_TABLE
    customerTable = Config.HBASE_CUSTOMER_TABLE


class KafkaConfig:
    """Configuration spécifique Kafka"""
    kafka_params = {
        "topic": Config.KAFKA_TOPIC,
        "bootstrap.servers": Config.KAFKA_BOOTSTRAP_SERVERS,
        "group.id": Config.KAFKA_GROUP_ID,
        "auto.offset.reset": Config.KAFKA_AUTO_OFFSET_RESET,
        "enable.auto.commit": False
    }


class SparkConfig:
    """Configuration spécifique Spark"""
    masterUrl = Config.SPARK_MASTER_URL
    appName = Config.SPARK_APP_NAME
    batchInterval = Config.SPARK_BATCH_INTERVAL
    preprocessingModelPath = Config.PREPROCESSING_MODEL_PATH
    modelPath = Config.FRAUD_MODEL_PATH