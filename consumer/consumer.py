import json
import os
import time
from datetime import datetime
import psycopg2
from confluent_kafka import Consumer, KafkaError

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "redpanda:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "stock_updates")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "postgres-stock-consumer")

PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")
PG_DB = os.getenv("POSTGRES_DB", "ecommerce_db")
PG_USER = os.getenv("POSTGRES_USER", "admin")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "password123")


def get_pg_connection():
    while True:
        try:
            conn = psycopg2.connect(
                host=PG_HOST,
                port=PG_PORT,
                dbname=PG_DB,
                user=PG_USER,
                password=PG_PASS
            )
            conn.autocommit = True
            print("Terhubung ke PostgreSQL.")
            return conn
        except Exception as e:
            print(f"Menunggu PostgreSQL siap... ({e})")
            time.sleep(3)


def init_table(conn):
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS realtime_stock_events (
                event_id VARCHAR(100) PRIMARY KEY,
                event_type VARCHAR(20) NOT NULL,
                order_id VARCHAR(100),
                product_id VARCHAR(100) NOT NULL,
                qty_change INT NOT NULL,
                remaining_stock INT,
                event_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)
    print("Tabel realtime_stock_events siap.")


def run_consumer():
    conn = get_pg_connection()
    init_table(conn)

    consumer_conf = {
        "bootstrap.servers": KAFKA_BROKER,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False
    }

    consumer = Consumer(consumer_conf)
    consumer.subscribe([KAFKA_TOPIC])
    print(f"Mulai mendengarkan topik '{KAFKA_TOPIC}' di {KAFKA_BROKER}...")

    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"Kafka error: {msg.error()}")
                continue

            try:
                payload = json.loads(msg.value().decode("utf-8"))

                # ID unik dari partition-offset Redpanda (mencegah duplikasi)
                unique_id = f"p{msg.partition()}-o{msg.offset()}"
                event_type = payload.get("event_type", "UNKNOWN")
                order_id = payload.get("order_id")
                product_id = payload.get("product_id", "UNKNOWN")

                # Tangani jumlah barang baik untuk SALE maupun RESTOCK
                if "qty_sold" in payload:
                    qty_change = -abs(int(payload["qty_sold"]))
                elif "qty_restocked" in payload:
                    qty_change = abs(int(payload["qty_restocked"]))
                else:
                    qty_change = int(payload.get("qty", 0))

                # Tangani sisa stok (remaining_stock / current_stock)
                remaining_stock = payload.get("remaining_stock") or payload.get("current_stock")

                # Ambil timestamp jika ada di JSON, jika tidak pakai waktu sekarang
                event_ts = payload.get("timestamp") or payload.get("event_timestamp") or datetime.now()

                with conn.cursor() as cur:
                    cur.execute("""
                        INSERT INTO realtime_stock_events (
                            event_id, event_type, order_id, product_id,
                            qty_change, remaining_stock, event_timestamp
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (event_id) DO NOTHING;
                    """, (
                        unique_id,
                        event_type,
                        order_id,
                        product_id,
                        qty_change,
                        remaining_stock,
                        event_ts
                    ))

                consumer.commit(asynchronous=False)
                print(f"[OK] {event_type} | {product_id} | Qty: {qty_change} | Sisa Stok: {remaining_stock}")

            except psycopg2.OperationalError:
                print("Koneksi PostgreSQL terputus, menyambungkan ulang...")
                conn = get_pg_connection()
            except Exception as e:
                print(f"Gagal memproses pesan: {e} | Raw: {msg.value()}")

    except KeyboardInterrupt:
        print("Menghentikan consumer...")
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    run_consumer()