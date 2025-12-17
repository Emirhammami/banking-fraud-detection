# streamlit_dashboard/hbase_reader.py

import happybase
import pandas as pd
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

HBASE_HOST = "localhost"
FRAUD_TABLE = "fraud_transaction"
NON_FRAUD_TABLE = "non_fraud_transaction"


def get_connection():
    return happybase.Connection(host=HBASE_HOST)


def read_table(table_name, limit=1000):
    conn = get_connection()
    table = conn.table(table_name)

    rows = []
    for key, data in table.scan(limit=limit):
        row = {k.decode().split(":")[1]: v.decode() for k, v in data.items()}
        rows.append(row)

    conn.close()
    return pd.DataFrame(rows)


def read_fraud_transactions(limit=500):
    return read_table(FRAUD_TABLE, limit)


def read_non_fraud_transactions(limit=500):
    return read_table(NON_FRAUD_TABLE, limit)


def read_fraud_stats():
    fraud_df = read_fraud_transactions()
    non_fraud_df = read_non_fraud_transactions()

    total = len(fraud_df) + len(non_fraud_df)
    fraud_count = len(fraud_df)
    non_fraud_count = len(non_fraud_df)

    fraud_rate = (fraud_count / total) * 100 if total > 0 else 0

    return {
        "total_transactions": total,
        "fraud_transactions": fraud_count,
        "non_fraud_transactions": non_fraud_count,
        "fraud_rate": fraud_rate
    }
