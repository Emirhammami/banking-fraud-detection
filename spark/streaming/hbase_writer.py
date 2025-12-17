"""
hbase_writer.py - Écrit les résultats dans HBase
"""
import logging

logger = logging.getLogger(__name__)


def write_to_hbase(df):
    """
    Écrit un DataFrame dans les tables HBase fraud_transaction et non_fraud_transaction
    
    Args:
        df: DataFrame Spark avec colonnes:
            - transaction_id
            - customer_id
            - amount
            - fraud_prob
            - is_fraud
    """
    
    def write_partition(rows):
        """Écrit une partition de données dans HBase"""
        import happybase
        
        try:
            # Connexion HBase
            connection = happybase.Connection(host='hbase', port=9090, timeout=30000)
            
            table_fraud = connection.table('fraud_transaction')
            table_nonfraud = connection.table('non_fraud_transaction')
            
            for row in rows:
                row_key = str(row.transaction_id).encode('utf-8')
                
                # Données à insérer
                data = {
                    b'info:transaction_id': str(row.transaction_id).encode('utf-8'),
                    b'info:customer_id': str(row.customer_id).encode('utf-8'),
                    b'info:amount': str(row.amount).encode('utf-8'),
                    b'info:fraud_prob': str(row.fraud_prob).encode('utf-8'),
                    b'info:is_fraud': str(int(row.is_fraud)).encode('utf-8'),
                    b'info:merchant': str(getattr(row, 'merchant', 'N/A')).encode('utf-8'),
                    b'info:location': str(getattr(row, 'location', 'N/A')).encode('utf-8'),
                    b'info:timestamp': str(getattr(row, 'timestamp', 'N/A')).encode('utf-8')
                }
                
                # Router vers la bonne table
                if row.is_fraud == 1.0 or row.is_fraud == 1:
                    table_fraud.put(row_key, data)
                else:
                    table_nonfraud.put(row_key, data)
            
            connection.close()
            
        except Exception as e:
            logger.error(f"❌ Error writing to HBase: {e}")
    
    # Appliquer l'écriture sur chaque partition
    df.foreachPartition(write_partition)
    logger.info("✅ Data written to HBase successfully")