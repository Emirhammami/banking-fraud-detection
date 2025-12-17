"""
config.py - Configuration pour Spark Streaming
(Copie simplifiée du config principal pour l'environnement Spark)
"""
import os


class SparkConfig:
    """Configuration Spark Streaming"""
    masterUrl = os.getenv('SPARK_MASTER_URL', 'spark://spark-master:7077')
    appName = os.getenv('SPARK_APP_NAME', 'FraudDetectionStreaming')
    batchInterval = int(os.getenv('SPARK_BATCH_INTERVAL', '10'))
    
    # Chemins des modèles ML
    preprocessingModelPath = os.getenv('PREPROCESSING_MODEL_PATH', '/models/preprocessing_pipeline')
    modelPath = os.getenv('FRAUD_MODEL_PATH', '/models/random_forest_model')
    
    # Checkpoint
    checkpointLocation = os.getenv('CHECKPOINT_PATH', '/tmp/spark-checkpoint')


class HBaseConfig:
    """Configuration HBase"""
    host = os.getenv('HBASE_HOST', 'hbase')
    port = int(os.getenv('HBASE_THRIFT_PORT', '9090'))
    keyspace = os.getenv('HBASE_NAMESPACE', 'default')
    
    fraudTable = 'fraud_transaction'
    nonFraudTable = 'non_fraud_transaction'
    kafkaOffsetTable = 'kafka_offset'
    customerTable = 'customer'


class KafkaConfig:
    """Configuration Kafka"""
    kafka_params = {
        "topic": os.getenv('KAFKA_TOPIC', 'creditcardTransaction'),
        "bootstrap.servers": os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092'),
        "group.id": os.getenv('KAFKA_GROUP_ID', 'fraud-detection-group'),
        "auto.offset.reset": os.getenv('KAFKA_AUTO_OFFSET_RESET', 'earliest')
    }