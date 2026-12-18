import os
import json
import time
import psycopg2
from kafka import KafkaConsumer

BROKER = os.getenv("REDPANDA_BROKER", "ecom_redpanda:9092")
DB_HOST = os.getenv("DB_HOST", "ecom_postgres")
DB_NAME = os.getenv("DB_NAME", "ecommerce_db")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASS = os.getenv("DB_PASS", "postgres")

def connect_postgres():
    while True:
        try:
            conn = psycopg2.connect(
                host=DB_HOST,
                database=DB_NAME,
                user=DB_USER,
                password=DB_PASS
            )
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS realtime_stock_events (
                        event_id VARCHAR(100) PRIMARY KEY,
                        event_type VARCHAR(20),
                        sku VARCHAR(50),
                        product_name VARCHAR(100),
                        quantity_change INT,
                        current_stock INT,
                        price NUMERIC,
                        event_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                    );
                """)
            print("[OK] Terhubung ke PostgreSQL & tabel realtime_stock_events siap.")
            return conn
        except Exception as e:
            print(f"[WAIT] Menunggu PostgreSQL siap... ({e})")
            time.sleep(3)

def connect_redpanda():
    while True:
        try:
            consumer = KafkaConsumer(
                'stock_updates',
                bootstrap_servers=[BROKER],
                auto_offset_reset='earliest',
                group_id='metabase_sink_group',
                value_deserializer=lambda m: json.loads(m.decode('utf-8'))
            )
            print("[OK] Terhubung ke Redpanda topic 'stock_updates'.")
            return consumer
        except Exception as e:
            print(f"[WAIT] Menunggu Redpanda broker siap... ({e})")
            time.sleep(3)

if __name__ == "__main__":
    conn = connect_postgres()
    consumer = connect_redpanda()
    cursor = conn.cursor()

    for message in consumer:
        data = message.value
        try:
            cursor.execute("""
                INSERT INTO realtime_stock_events 
                (event_id, event_type, sku, product_name, quantity_change, current_stock, price, event_timestamp)
                VALUES (%s, %s, %s, %s, %s, %s, %s, COALESCE(%s, CURRENT_TIMESTAMP))
                ON CONFLICT (event_id) DO NOTHING;
            """, (
                data.get("event_id"),
                data.get("event_type"),
                data.get("sku"),
                data.get("product_name"),
                data.get("quantity_change", data.get("quantity")),
                data.get("current_stock"),
                data.get("price"),
                data.get("timestamp")
            ))
            print(f"[STREAM -> DB] {data.get('event_type')} | {data.get('product_name')} | ID: {data.get('event_id')}")
        except Exception as e:
            print(f"[ERROR] Gagal menyimpan pesan: {e}")
            conn = connect_postgres()
            cursor = conn.cursor()