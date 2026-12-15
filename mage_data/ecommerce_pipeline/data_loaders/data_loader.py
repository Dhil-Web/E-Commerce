import psycopg2
import pandas as pd

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader

@data_loader
def load_data_from_postgres(*args, **kwargs):
    """
    Menarik data transaksi berstatus 'paid' dari database operasional PostgreSQL
    """
    conn = psycopg2.connect(
        host="postgres",
        database="ecommerce_db",
        user="admin",
        password="password123"
    )
    
    query = """
        SELECT 
            order_id,
            product_id,
            quantity,
            total_amount,
            cogs,
            order_status,
            created_at
        FROM orders 
        WHERE order_status = 'paid';
    """
    
    df = pd.read_sql(query, conn)
    conn.close()
    
    print(f"📥 Berhasil menarik {len(df)} baris transaksi 'paid' dari PostgreSQL.")
    return df