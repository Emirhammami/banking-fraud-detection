import happybase
import pandas as pd
import logging
import os
from datetime import datetime, timedelta

logger = logging.getLogger(__name__)


def get_hbase_connection():
    """Crée une connexion HBase"""
    host = os.getenv('HBASE_HOST', 'localhost')
    port = int(os.getenv('HBASE_THRIFT_PORT', '9090'))
    
    try:
        connection = happybase.Connection(host=host, port=port, timeout=10000)
        return connection
    except Exception as e:
        logger.error(f"Cannot connect to HBase: {e}")
        return None


def read_fraud_stats():
    """
    Lit les statistiques de fraude depuis HBase
    
    Returns:
        dict avec:
            - total_txn: Total de transactions
            - total_fraud: Transactions frauduleuses
            - total_non_fraud: Transactions légitimes
            - fraud_rate: Taux de fraude (%)
            - daily_df: DataFrame avec tendance quotidienne
    """
    connection = get_hbase_connection()
    
    if not connection:
        return {
            'total_txn': 0,
            'total_fraud': 0,
            'total_non_fraud': 0,
            'fraud_rate': 0.0,
            'daily_df': pd.DataFrame()
        }
    
    try:
        # Compter les fraudes
        table_fraud = connection.table('fraud_transaction')
        fraud_count = sum(1 for _ in table_fraud.scan(limit=100000))
        
        # Compter les non-fraudes
        table_non_fraud = connection.table('non_fraud_transaction')
        non_fraud_count = sum(1 for _ in table_non_fraud.scan(limit=100000))
        
        total_txn = fraud_count + non_fraud_count
        fraud_rate = (fraud_count / total_txn * 100) if total_txn > 0 else 0
        
        # Tendance quotidienne (simulée pour démo)
        dates = pd.date_range(end=datetime.now(), periods=7, freq='D')
        daily_df = pd.DataFrame({
            'date': dates,
            'total': [total_txn // 7] * 7,
            'frauds': [fraud_count // 7] * 7
        })
        
        connection.close()
        
        return {
            'total_txn': total_txn,
            'total_fraud': fraud_count,
            'total_non_fraud': non_fraud_count,
            'fraud_rate': fraud_rate,
            'daily_df': daily_df
        }
    
    except Exception as e:
        logger.error(f"Error reading from HBase: {e}")
        connection.close()
        
        return {
            'total_txn': 0,
            'total_fraud': 0,
            'total_non_fraud': 0,
            'fraud_rate': 0.0,
            'daily_df': pd.DataFrame()
        }