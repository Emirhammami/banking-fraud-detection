"""
streaming.py - Job Spark Streaming principal
Lit depuis Kafka, applique le modèle ML, écrit dans HBase
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, udf
from pyspark.sql.types import DoubleType
from pyspark.ml import PipelineModel
from pyspark.ml.classification import RandomForestClassificationModel
import logging
import os

# Logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Configs
from config import SparkConfig, KafkaConfig
from hbase_writer import write_to_hbase
from kafka_source import get_kafka_source, parse_kafka_messages


# ======================================================
# Spark Session
# ======================================================
def create_spark_session():
    spark = SparkSession.builder \
        .appName(SparkConfig.appName) \
        .master(SparkConfig.masterUrl) \
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0"
        ) \
        .config(
            "spark.sql.streaming.checkpointLocation",
            SparkConfig.checkpointLocation
        ) \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    return spark


# ======================================================
# Load ML Models
# ======================================================
def load_ml_models():
    try:
        preprocessing = PipelineModel.load(SparkConfig.preprocessingModelPath)
        model = RandomForestClassificationModel.load(SparkConfig.modelPath)
        logger.info("✅ ML models loaded")
        return preprocessing, model
    except Exception as e:
        logger.warning("⚠️ ML models not found, fallback to rules")
        return None, None


# ======================================================
# Rule-based fallback
# ======================================================
def rule_based_detection(df):
    def fraud_score(amount):
        if amount > 10000:
            return 0.9
        elif amount > 5000:
            return 0.7
        elif amount > 2000:
            return 0.4
        return 0.1

    fraud_udf = udf(fraud_score, DoubleType())

    df = df.withColumn("fraud_prob", fraud_udf(col("amount")))
    df = df.withColumn("is_fraud", (col("fraud_prob") >= 0.5).cast("int"))

    return df


# ======================================================
# Main Streaming Job
# ======================================================
def main():
    spark = create_spark_session()

    preprocessing_model, rf_model = load_ml_models()

    # Kafka Source
    kafka_df = get_kafka_source(spark, KafkaConfig.kafka_params)

    # Parse JSON
    transactions_df = parse_kafka_messages(kafka_df)

    # ==================================================
    # Apply Fraud Detection
    # ==================================================
    if preprocessing_model and rf_model:
        logger.info("🧠 Using ML-based fraud detection")

        processed_df = preprocessing_model.transform(transactions_df)
        prediction_df = rf_model.transform(processed_df)

        final_df = prediction_df \
            .withColumnRenamed("probability", "fraud_prob") \
            .withColumn("is_fraud", col("prediction").cast("int"))

    else:
        logger.info("🛑 Using rule-based fraud detection")
        final_df = rule_based_detection(transactions_df)

    # ==================================================
    # Write to HBase
    # ==================================================
    query = final_df.writeStream \
        .foreachBatch(lambda df, _: write_to_hbase(df)) \
        .outputMode("update") \
        .start()

    query.awaitTermination()


if __name__ == "__main__":
    main()
