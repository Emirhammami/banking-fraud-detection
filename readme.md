# Banking Fraud Detection – Real-Time Streaming System

## Overview
This project implements a real-time fraud detection system using:
- Kafka for streaming ingestion
- Spark Structured Streaming for real-time ML inference
- HBase for transactional storage (Bronze → Silver)
- Streamlit for live dashboard visualization
- Docker for full containerized orchestration

## Architecture
CSV → Kafka → Spark Streaming → HBase → Streamlit Dashboard

## Features
- Real-time transaction ingestion
- Fraud probability prediction using ML models
- Transaction classification into:
  - fraud_transaction
  - non_fraud_transaction
- Live dashboard with KPIs and fraud highlighting

## Tech Stack
- Apache Kafka
- Apache Spark 3.4
- HBase
- Streamlit
- Docker & Docker Compose
- Python (PySpark, kafka-python)

## How to Run
```bash
cd docker
docker compose up --build
