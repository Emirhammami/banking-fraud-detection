"""
streaming.py - Job Spark Streaming principal
Lit depuis Kafka, applique le modèle ML, écrit dans HBase
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, udf, current_timestamp
from pyspark.sql.types import DoubleType
from pyspark.ml import PipelineModel
from pyspark.ml.classification import RandomForestClassificationModel
import logging
import os
import sys

# Configuration du logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Import des configs
from config import SparkConfig, HBaseConfig, KafkaConfig
from hbase_writer import write_to_hbase

def create_spark_session():
    """Crée la SparkSession avec les packages Kafka"""
    logger.info("Creating Spark Session...")
    
    spark = SparkSession.builder \
        .appName(SparkConfig.appName) \
        .master(SparkConfig.masterUrl) \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0") \
        .config("spark.sql.streaming.checkpointLocation", SparkConfig.checkpointLocation) \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    logger.info(f"✅ Spark Session created: {spark.version}")
    logger.info(f"Master: {SparkConfig.masterUrl}")
    
    return spark


def load_ml_models():
    """Charge les modèles ML pré-entraînés"""
    logger.info("Loading ML models...")
    
    # Vérifier si les modèles existent
    preprocessing_path = SparkConfig.preprocessingModelPath
    model_path = SparkConfig.modelPath
    
    if not os.path.exists(preprocessing_path):
        logger.warning(f"⚠️ Preprocessing model not found: {preprocessing_path}")
        logger.warning("⚠️ Will use simple rule-based detection instead")
        return None, None
    
    if not os.path.exists(model_path):
        logger.warning(f"⚠️ Random Forest model not found: {model_path}")
        logger.warning("⚠️ Will use simple rule-based detection instead")
        return None, None
    
    try:
        preprocessing_model = PipelineModel.load(preprocessing_path)
        rf_model = RandomForestClassificationModel.load(model_path)
        
        logger.info("✅ ML models loaded successfully")
        return preprocessing_model, rf_model
    
    except Exception as e:
        logger.error(f"❌ Error loading models: {e}")
        logger.warning("⚠️ Falling back to rule-based detection")
        return None, None


def simple_fraud_detection(df):
    """
    Détection de fraude basée sur des règles simples (fallback si pas de ML)
    
    Règles:
    - Montant > 5000 → Fraud probable
    - Montant > 10000 → Fraud haute probabilité
    """
    logger.info("Using simple rule-based fraud detection...")
    
    # UDF pour calculer la probabilité de fraude
    def calculate_fraud_prob(amount):
        if amount > 10000:
            return 0.9
        elif amount > 5000:
            return 0.7
        elif amount > 2000:
            return 0.4
        else:
            return 0.1
    
    fraud_prob_udf = udf(calculate_fraud_prob, DoubleType())
    
    # Ajouter les colonnes de prédiction
    df = df.withColumn("fraud_prob", fraud_prob_udf(col("amount")))
    df = df.withColumn("is_fraud", (col("fraud_prob") >= 0.5).cast("double"))
    
    return df


def ml_fraud_detection(df, preprocessing_model, rf_model):
    logger.info("Using ML-based fraud detection...")
    # Preprocessing
    processed_df = preprocessing_model.transform(df)

    # Prédiction
    raw_pred = rf_model.transform(processed_df)

# Extraire la probabilité de la classe "fraude" (classe 1)
    def extract_prob(probability_vector):
        try:
            return float(probability_vector[1])
        except:
            return 0.0
    prob_udf = udf(extract_prob, DoubleType())

    prediction_df = raw_pred.withColumn("fraud_prob", prob_udf(col("probability")))
    prediction_df = prediction_df.withColumn("is_fraud", (col("fraud_prob") >= 0.5).cast("double"))

    return prediction_df

def process_stream(spark, preprocessing_model, rf_model):
    """Pipeline de traitement streaming complet"""
    logger.info("=" * 80)
    logger.info("STARTING FRAUD DETECTION STREAMING JOB")
    logger.info("=" * 80)

    # 1. Lire depuis Kafka
    logger.info("Step 1: Reading from Kafka...")

    kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KafkaConfig.kafka_params['bootstrap.servers']) \
    .option("subscribe", KafkaConfig.kafka_params['topic']) \
    .option("startingOffsets", "earliest") \
    .option("failOnDataLoss", "false") \
    .load()

    logger.info(f"✅ Connected to Kafka topic: {KafkaConfig.kafka_params['topic']}")

    # 2. Parser le JSON
    from pyspark.sql.functions import from_json
    from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

    schema = StructType([
    StructField("transaction_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("amount", DoubleType()),
    StructField("merchant", StringType()),
    StructField("merchant_category", StringType()),
    StructField("location", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("timestamp", StringType()),
    StructField("is_fraud", IntegerType())
    ])

    transactions_df = kafka_df.select(
        from_json(col("value").cast("string"), schema).alias("data")
        ).select("data.*")

    logger.info("✅ Kafka messages parsed")

    # 3. Détection de fraude
    if preprocessing_model and rf_model:
        predictions_df = ml_fraud_detection(transactions_df, preprocessing_model, rf_model)
    else:
        predictions_df = simple_fraud_detection(transactions_df)

    # 4. Sélectionner les colonnes finales
    final_df = predictions_df.select(
    col("transaction_id"),
    col("customer_id"),
    col("amount"),
    col("merchant"),
    col("location"),
    col("timestamp"),
    col("fraud_prob"),
    col("is_fraud")
    )

    logger.info("✅ Fraud detection pipeline configured")

    # 5. Écrire vers HBase
    logger.info("Step 2: Writing to HBase...")

    query = final_df.writeStream \
    .foreachBatch(lambda batch_df, batch_id: write_to_hbase_batch(batch_df, batch_id)) \
    .outputMode("append") \
    .option("checkpointLocation", SparkConfig.checkpointLocation) \
    .start()

    logger.info("✅ Streaming query started")
    logger.info("=" * 80)
    logger.info("🔄 PROCESSING TRANSACTIONS IN REAL-TIME...")
    logger.info("=" * 80)

    return query

def write_to_hbase_batch(batch_df, batch_id):
    """Écrit un batch dans HBase ET Kafka"""
    import json
    from kafka import KafkaProducer
    
    count = batch_df.count()
    
    if count > 0:
        logger.info(f"📦 Processing batch {batch_id} with {count} transactions")
        
        # Write to HBase
        write_to_hbase(batch_df)
        
        # ALSO write to Kafka for dashboard
        try:
            producer = KafkaProducer(
                bootstrap_servers='kafka:9092',
                value_serializer=lambda v: json.dumps(v).encode('utf-8')
            )
            
            for row in batch_df.collect():
                message = {
                    'transaction_id': row.transaction_id,
                    'customer_id': row.customer_id,
                    'amount': float(row.amount),
                    'merchant': row.merchant if hasattr(row, 'merchant') else 'N/A',
                    'location': row.location if hasattr(row, 'location') else 'N/A',
                    'timestamp': str(row.timestamp) if hasattr(row, 'timestamp') else 'N/A',
                    'fraud_prob': float(row.fraud_prob),
                    'is_fraud': int(row.is_fraud)
                }
                producer.send('classifiedTransactions', message)
            
            producer.flush()
            logger.info(f"✅ Published {count} transactions to Kafka")
        
        except Exception as e:
            logger.error(f"❌ Error publishing to Kafka: {e}")

def graceful_shutdown(query):
    """Gestion de l'arrêt gracieux"""
    logger.info("Waiting for shutdown signal...")
    shutdown_marker = "/tmp/shutdownmarker"
    try:
        while True:
            if os.path.exists(shutdown_marker):
                logger.info("🛑 Shutdown marker detected, stopping gracefully...")
                query.stop()
                break
        
            # Attendre
            if query.awaitTermination(timeout=5):
                break
    except KeyboardInterrupt:
        logger.info("🛑 KeyboardInterrupt received, stopping streaming query...")
        query.stop()
    logger.info("✅ Streaming job stopped gracefully.")

def main():
    """Point d'entrée principal"""
    spark = create_spark_session()
    
    preprocessing_model, rf_model = load_ml_models()
    
    query = process_stream(spark, preprocessing_model, rf_model)
    
    graceful_shutdown(query)

    logger.info("Stopping Spark Session...")
    spark.stop()

if __name__ == "__main__":
    main()