"""
kafka_source.py - Interface Spark Streaming pour lire depuis Kafka
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
import logging

logger = logging.getLogger(__name__)


def get_transaction_schema():
    """Définit le schéma des transactions"""
    return StructType([
        StructField("transaction_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("amount", DoubleType(), False),
        StructField("merchant", StringType(), True),
        StructField("merchant_category", StringType(), True),
        StructField("location", StringType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("timestamp", StringType(), False),
        StructField("is_fraud", IntegerType(), True)
    ])


def get_kafka_source(spark, kafka_params):
    """
    Crée un DataFrame Spark Streaming depuis Kafka
    
    Args:
        spark: SparkSession
        kafka_params: Dictionnaire de configuration Kafka
    
    Returns:
        DataFrame Spark Streaming
    """
    logger.info("Creating Kafka streaming source...")
    
    bootstrap_servers = kafka_params.get('bootstrap.servers', 'kafka:9092')
    topic = kafka_params.get('topic', 'creditcardTransaction')
    
    logger.info(f"Kafka Bootstrap Servers: {bootstrap_servers}")
    logger.info(f"Kafka Topic: {topic}")
    
    # Lire depuis Kafka
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", bootstrap_servers) \
        .option("subscribe", topic) \
        .option("startingOffsets", "earliest") \
        .option("failOnDataLoss", "false") \
        .load()
    
    logger.info("✅ Kafka source created successfully")
    
    return df


def parse_kafka_messages(kafka_df):
    """
    Parse les messages Kafka (JSON) en DataFrame structuré
    
    Args:
        kafka_df: DataFrame Kafka brut (key, value, timestamp, etc.)
    
    Returns:
        DataFrame avec colonnes de transaction
    """
    schema = get_transaction_schema()
    
    # Extraire et parser le JSON
    parsed_df = kafka_df.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select("data.*")
    
    logger.info("✅ Kafka messages parsed successfully")
    
    return parsed_df