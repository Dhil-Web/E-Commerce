# 👟 E-Commerce Real-Time & Batch Data Pipeline

Proyek ini adalah simulasi arsitektur *data engineering* modern untuk toko e-commerce sepatu yang menggabungkan pemrosesan **Real-Time Streaming** (untuk pemantauan stok langsung & *low-stock alert*) dan **Batch Processing** (untuk analitik penjualan harian).

---

## 🏗️ Arsitektur & Komponen Sistem

Aplikasi ini berjalan menggunakan **Docker Compose** dengan layanan berikut:

1. **PostgreSQL (`ecom_postgres`)**: Database operasional utama yang menyimpan tabel transaksi (`orders`), master stok (`inventory`), dan log pergerakan stok real-time (`realtime_stock_events`).
2. **Redpanda (`ecom_redpanda`)**: *Streaming data platform* (kompatibel dengan Apache Kafka) untuk mengalirkan event perubahan stok secara *real-time* melalui topik `stock_updates`.
3. **Redpanda Console (`ecom_redpanda_console`)**: Antarmuka web untuk memantau topik, pesan, dan *consumer group* pada Redpanda.
4. **Mage AI (`ecom_mage`)**: *Data pipeline orchestrator* untuk menjalankan proses ETL/Batch ingestion penjualan.
5. **Adminer (`ecom_adminer`)**: Antarmuka web ringan untuk mengelola dan melihat isi tabel database PostgreSQL.
6. **Metabase (`ecom_metabase`)**: *Business Intelligence (BI) Dashboard* untuk visualisasi data penjualan dan stok.
7. **Stock Consumer Worker (`ecom_stock_consumer`)**: Layanan *background worker* berbasis Python yang membaca event dari Redpanda dan menyimpannya ke tabel `realtime_stock_events` di PostgreSQL.
8. **Transaction Simulator (`transaction_simulator.py`)**: Aplikasi CLI interaktif untuk mensimulasikan transaksi penjualan, penambahan stok (*restock*), dan pengecekan stok.

---

## 📁 Struktur Direktori

Pastikan struktur folder proyek Anda tersusun seperti berikut sebelum menjalankan aplikasi (khususnya penempatan `stock_consumer_worker.py` di dalam folder `scripts/` agar terbaca oleh volume Docker):

```text
ecommerce-pipeline/
├── docker-compose.yml
├── requirements.txt
├── transaction_simulator.py
├── stock_consumer.py
├── consumer.py
├── README.md
└── scripts/
    └── stock_consumer_worker.py
```

> **Catatan:** Buat folder `scripts` dan pindahkan file `stock_consumer_worker.py` ke dalamnya jika belum berada di dalam folder tersebut.

---

## ⚙️ Prasyarat (Prerequisites)

Pastikan perangkat Anda sudah terinstal:
* **Docker** dan **Docker Compose**
* **Python 3.8+** (untuk menjalankan simulator transaksi & monitor CLI lokal)
* **pip** (Python package manager)

---

## 🚀 Langkah-Langkah Menjalankan Aplikasi

### 1. Jalankan Infrastruktur Docker
Buka terminal di direktori utama proyek, lalu jalankan perintah berikut untuk membangun dan menyalakan semua container di latar belakang (*detached mode*):

```bash
docker compose up -d
```

Tunggu beberapa saat hingga seluruh container berstatus `Running` / `Healthy`. Anda dapat mengecek status container dengan:

```bash
docker compose ps
```

### 2. Instal Dependensi Python Lokal
Untuk menjalankan skrip simulator (`transaction_simulator.py`) dan monitor CLI (`stock_consumer.py`) dari komputer host Anda, instal library Python yang dibutuhkan:

```bash
pip install kafka-python psycopg2-binary confluent-kafka
```

### 3. Jalankan Monitor Real-Time Alert (Opsional)
Buka terminal baru untuk memantau peringatan stok menipis (*Low Stock Alert* jika sisa stok `< 5`) secara langsung di konsol:

```bash
python stock_consumer.py
```

### 4. Jalankan Simulator Transaksi E-Commerce
Buka terminal lainnya dan jalankan simulator interaktif:

```bash
python transaction_simulator.py
```

Anda akan disuguhkan menu interaktif:
* **Menu `1` (Simulasi Penjualan):** Masukkan jumlah transaksi (misal: `10`). Skrip akan membuat order acak setiap 2 detik, mengurangi stok di PostgreSQL, dan mengirimkan event `SALE` ke Redpanda.
* **Menu `2` (Tambah Stok / Restock):** Pilih jenis sepatu (`Sepatu A`, `Sepatu B`, atau `Sepatu C`) dan jumlah tambahan stok. Event `RESTOCK` akan dikirim ke Redpanda.
* **Menu `3` (Cek Sisa Stok Terkini):** Menampilkan sisa stok dan waktu pembaruan terakhir langsung dari database.
* **Menu `4` (Keluar):** Menutup koneksi database dan broker dengan aman.

---

## 🌐 Daftar Akses Antarmuka Web (Web UI)

Setelah container berjalan, Anda dapat mengakses berbagai layanan melalui browser:

| Layanan | URL Akses | Kredensial / Keterangan |
| :--- | :--- | :--- |
| **Redpanda Console** | `http://localhost:8080` | Pantau pesan masuk di topik `stock_updates` secara real-time. |
| **Adminer (DB UI)** | `http://localhost:8081` | **System:** PostgreSQL<br>**Server:** `postgres`<br>**Username:** `admin`<br>**Password:** `password123`<br>**Database:** `ecommerce_db` |
| **Mage AI** | `http://localhost:6789` | Kelola dan jalankan *batch pipeline* (`ecommerce_pipeline`). |
| **Metabase** | `http://localhost:3000` | Buat akun admin saat pertama kali membuka, lalu hubungkan ke PostgreSQL (`host: postgres`, `port: 5432`, `db: ecommerce_db`, `user: admin`, `pass: password123`). |

---

## 🗄️ Skema Tabel PostgreSQL

Aplikasi ini secara otomatis membuat 3 tabel utama di dalam database `ecommerce_db`:

1. **`inventory`**: Menyimpan data master produk (`Sepatu A`, `Sepatu B`, `Sepatu C`), harga jual, modal, dan stok terkini.
2. **`orders`**: Menyimpan riwayat transaksi penjualan (`order_id`, `product_id`, `quantity`, `total_amount`, `cogs`, `order_status`, `created_at`).
3. **`realtime_stock_events`**: Menyimpan log seluruh pergerakan stok yang masuk dari Redpanda untuk kebutuhan audit dan visualisasi *real-time* di Metabase.

---

## 🛑 Menghentikan Aplikasi

Untuk menghentikan seluruh layanan container tanpa menghapus data database:

```bash
docker compose down
```

Jika ingin menghentikan layanan sekaligus menghapus seluruh data volume database (reset awal):

```bash
docker compose down -v
```
