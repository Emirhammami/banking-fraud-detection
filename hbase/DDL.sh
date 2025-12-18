#!/bin/bash
# DDL.sh - Création des tables HBase

echo "Creating HBase tables for Fraud Detection System..."
echo "=================================================="

# Create fraud_transaction table
echo "Creating fraud_transaction table..."
echo "create 'fraud_transaction', 'info'" | hbase shell -n

# Create non_fraud_transaction table
echo "Creating non_fraud_transaction table..."
echo "create 'non_fraud_transaction', 'info'" | hbase shell -n

# Create kafka_offset table
echo "Creating kafka_offset table..."
echo "create 'kafka_offset', 'info'" | hbase shell -n

# Create customer table
echo "Creating customer table..."
echo "create 'customer', 'info'" | hbase shell -n

echo "=================================================="
echo "✅ All tables created successfully!"
echo ""
echo "Verifying tables..."
echo "list" | hbase shell -n