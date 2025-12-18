import pandas as pd
from faker import Faker
import random
from datetime import datetime, timedelta
import os

fake = Faker()

def generate_transactions(num_transactions=10000, fraud_rate=0.05):
    """
    Génère des transactions bancaires synthétiques
    
    Args:
        num_transactions: Nombre de transactions à générer
        fraud_rate: Taux de fraude (0.05 = 5%)
    
    Returns:
        DataFrame pandas
    """
    print(f"Generating {num_transactions} transactions with {fraud_rate*100}% fraud rate...")
    
    transactions = []
    
    for i in range(num_transactions):
        is_fraud = random.random() < fraud_rate
        
        # Montants différents selon fraude
        if is_fraud:
            amount = random.uniform(5000, 50000)
        else:
            amount = random.uniform(10, 2000)
        
        # Transaction
        transaction = {
            'transaction_id': f'TXN{i:08d}',
            'customer_id': f'CUST{random.randint(0, 999):06d}',
            'amount': round(amount, 2),
            'merchant': fake.company(),
            'merchant_category': random.choice(['retail', 'food', 'gas', 'entertainment', 'travel', 'online']),
            'location': fake.city(),
            'latitude': float(fake.latitude()),
            'longitude': float(fake.longitude()),
            'timestamp': (datetime.now() - timedelta(days=random.randint(0, 30))).strftime('%Y-%m-%d %H:%M:%S'),
            'is_fraud': int(is_fraud)
        }
        
        transactions.append(transaction)
        
        if (i + 1) % 1000 == 0:
            print(f"  Generated {i + 1}/{num_transactions}...")
    
    df = pd.DataFrame(transactions)
    
    print(f"✅ Generated {len(df)} transactions")
    print(f"   - Fraudulent: {df['is_fraud'].sum()}")
    print(f"   - Legitimate: {len(df) - df['is_fraud'].sum()}")
    
    return df


if __name__ == "__main__":
    # Créer le dossier bronze s'il n'existe pas
    os.makedirs('../bronze', exist_ok=True)
    
    # Générer les transactions
    df_transactions = generate_transactions(num_transactions=10000, fraud_rate=0.05)
    
    # Sauvegarder
    output_path = '../bronze/transactions.csv'
    df_transactions.to_csv(output_path, index=False)
    
    print(f"✅ Data saved to {output_path}")
    print(f"📊 File size: {os.path.getsize(output_path) / 1024:.2f} KB")