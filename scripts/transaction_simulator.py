import json, time, random
import psycopg2
from kafka import KafkaProducer
from datetime import datetime

# Koneksi ke PostgreSQL
conn = psycopg2.connect(
    host="localhost", database="ecommerce_db", user="admin", password="password123"
)
cur = conn.cursor()

# 1. Buat tabel orders (untuk transaksi) & inventory (untuk merekam stok terakhir)
cur.execute("""
    CREATE TABLE IF NOT EXISTS orders (
        order_id VARCHAR(50) PRIMARY KEY,
        product_id VARCHAR(50),
        quantity INT,
        total_amount NUMERIC,
        cogs NUMERIC,
        order_status VARCHAR(20),
        created_at TIMESTAMP
    );

    CREATE TABLE IF NOT EXISTS inventory (
        product_id VARCHAR(50) PRIMARY KEY,
        harga NUMERIC,
        modal NUMERIC,
        stok INT,
        updated_at TIMESTAMP
    );
""")

# Isi data awal HANYA JIKA tabel inventory masih kosong (stok awal masing-masing 10)
cur.execute("""
    INSERT INTO inventory (product_id, harga, modal, stok, updated_at)
    VALUES 
        ('Sepatu A', 200000, 120000, 10, NOW()),
        ('Sepatu B', 500000, 300000, 10, NOW()),
        ('Sepatu C', 700000, 420000, 10, NOW())
    ON CONFLICT (product_id) DO NOTHING;
""")
conn.commit()

# Koneksi ke Redpanda
producer = KafkaProducer(
    bootstrap_servers=['localhost:19092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def cek_stok():
    cur.execute("SELECT product_id, harga, stok, updated_at FROM inventory ORDER BY product_id;")
    rows = cur.fetchall()
    print("\n📦 === STOK SEPATU TERKINI ===")
    for r in rows:
        print(f"• {r[0]} | Harga: Rp{int(r[1]):,} | Sisa Stok: {r[2]} pasang (Update: {r[3].strftime('%H:%M:%S')})")
    print("==============================\n")

def tambah_stok():
    cek_stok()
    print("Pilih tipe sepatu yang ingin ditambah stoknya:")
    print("1. Sepatu A")
    print("2. Sepatu B")
    print("3. Sepatu C")
    pilihan = input("Masukkan pilihan (1/2/3): ").strip()
    
    mapping = {"1": "Sepatu A", "2": "Sepatu B", "3": "Sepatu C"}
    if pilihan not in mapping:
        print("❌ Pilihan tidak valid.")
        return

    produk = mapping[pilihan]
    try:
        jumlah_tambah = int(input(f"Masukkan jumlah tambahan pasang untuk {produk}: "))
        if jumlah_tambah <= 0:
            print("❌ Jumlah harus lebih dari 0.")
            return
    except ValueError:
        print("❌ Masukkan angka yang valid.")
        return

    # Update stok di PostgreSQL
    cur.execute("""
        UPDATE inventory 
        SET stok = stok + %s, updated_at = %s 
        WHERE product_id = %s 
        RETURNING stok;
    """, (jumlah_tambah, datetime.now(), produk))
    stok_baru = cur.fetchone()[0]
    conn.commit()

    # Kirim event restock ke Redpanda agar jalur streaming juga tercatat
    event = {
        "event_type": "RESTOCK",
        "product_id": produk,
        "qty_added": jumlah_tambah,
        "remaining_stock": stok_baru,
        "timestamp": datetime.now().isoformat()
    }
    producer.send('stock_updates', event)
    producer.flush()

    print(f"✅ Berhasil menambah {jumlah_tambah} pasang {produk}. Total stok sekarang: {stok_baru} pasang.\n")

def simulasi_penjualan():
    try:
        jumlah_tx = int(input("Berapa kali transaksi yang ingin disimulasikan? (misal: 10): "))
    except ValueError:
        jumlah_tx = 10

    for i in range(1, jumlah_tx + 1):
        # Ambil stok terbaru langsung dari PostgreSQL
        cur.execute("SELECT product_id, harga, modal, stok FROM inventory WHERE stok > 0;")
        tersedia = cur.fetchall()

        if not tersedia:
            print("⚠️ Semua stok sepatu habis! Silakan pilih menu Restock terlebih dahulu.\n")
            break

        # Pilih acak dari sepatu yang stoknya masih > 0
        produk, harga, modal_satuan, stok_saat_ini = random.choice(tersedia)
        qty = random.randint(1, min(2, stok_saat_ini))
        stok_baru = stok_saat_ini - qty

        order_id = f"INV-2026-{random.randint(1000,9999)}"
        harga_jual = int(harga) * qty
        modal = int(modal_satuan) * qty
        waktu_sekarang = datetime.now()

        # 1. Simpan transaksi ke tabel orders
        cur.execute(
            "INSERT INTO orders VALUES (%s, %s, %s, %s, %s, %s, %s)",
            (order_id, produk, qty, harga_jual, modal, 'paid', waktu_sekarang)
        )
        
        # 2. Rekam stok terakhir ke tabel inventory
        cur.execute(
            "UPDATE inventory SET stok = %s, updated_at = %s WHERE product_id = %s",
            (stok_baru, waktu_sekarang, produk)
        )
        conn.commit()

        # 3. Kirim Event ke Jalur Real-Time (Redpanda)
        event = {
            "event_type": "SALE",
            "order_id": order_id,
            "product_id": produk,
            "qty_sold": qty,
            "remaining_stock": stok_baru,
            "timestamp": waktu_sekarang.isoformat()
        }
        producer.send('stock_updates', event)
        producer.flush()

        print(f"✅ [{i}/{jumlah_tx}] {order_id} | {produk} (x{qty}) | Rp{harga_jual:,} | Sisa Stok: {stok_baru}")
        time.sleep(2)

# Menu Utama Interaktif
while True:
    print("=== E-COMMERCE SEPATU SIMULATOR ===")
    print("1. Jalankan Simulasi Penjualan (Stream & Order)")
    print("2. Tambah Stok Sepatu (Restock)")
    print("3. Cek Sisa Stok Terkini")
    print("4. Keluar")
    menu = input("Pilih menu (1-4): ").strip()

    if menu == "1":
        simulasi_penjualan()
    elif menu == "2":
        tambah_stok()
    elif menu == "3":
        cek_stok()
    elif menu == "4":
        print("Menutup koneksi...")
        break
    else:
        print("❌ Pilihan tidak valid.\n")

cur.close()
conn.close()
producer.close()