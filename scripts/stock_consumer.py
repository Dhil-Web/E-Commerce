import json
from kafka import KafkaConsumer

consumer = KafkaConsumer(
    'stock_updates',
    bootstrap_servers=['localhost:19092'],
    auto_offset_reset='latest',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("🟢 Memantau pergerakan stok secara REAL-TIME...")
for message in consumer:
    data = message.value
    sku = data['product_id']
    sisa_stok = data['remaining_stock']

    print(f"[UPDATE STOK] Produk {sku} terjual {data['qty_sold']} unit. Sisa stok: {sisa_stok}")

    if sisa_stok < 5:
        print(f"🚨 LOW STOCK ALERT: Segera restock {sku}! Sisa tinggal {sisa_stok} unit!")