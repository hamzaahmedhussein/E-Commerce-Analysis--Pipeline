import pandas as pd
from sqlalchemy import create_engine
import os
import time
DB_USER = "admin"
DB_PASS = "password123"
DB_NAME = "olist_retail_db"
DB_HOST = "postgres_source"

DATABASE_URL = os.getenv(
    "DATABASE_URL", 
    f"postgresql://{DB_USER}:{DB_PASS}@{DB_HOST}:5432/{DB_NAME}"
)

def load_data():
    print(f"Connecting to: {DATABASE_URL} ...")
    
    engine = create_engine(DATABASE_URL)
    conn = None
    
    for i in range(5):
        try:
            conn = engine.connect()
            print("Connected to Database!")
            break
        except Exception as e:
            print(f"Database not ready yet... retrying ({i+1}/5)")
            time.sleep(5)
    
    if not conn:
        print("Error: Could not connect to Postgres after 5 attempts.")
        return

    files = {
        'customers': 'olist_customers_dataset.csv',
        'orders': 'olist_orders_dataset.csv',
        'order_items': 'olist_order_items_dataset.csv',
        'products': 'olist_products_dataset.csv'
    }

    data_path = '/data_source' 

    for table, filename in files.items():
        filepath = os.path.join(data_path, filename)
        if os.path.exists(filepath): 
            print(f"Loading {table} from {filename}...")
            df = pd.read_csv(filepath)
            df.to_sql(table, conn, if_exists='replace', index=False)
            print(f"Success! Loaded {len(df)} rows into '{table}'.")
        else:
            print(f"Warning: could not find {filename} at {filepath}")

    conn.close()
    print("Database seeding complete!")

if __name__ == "__main__":
    load_data()