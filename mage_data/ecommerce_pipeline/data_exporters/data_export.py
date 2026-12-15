from sqlalchemy import create_engine
import pandas as pd

if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter

@data_exporter
def export_data_to_postgres(df: pd.DataFrame, *args, **kwargs):
    """
    Menyimpan hasil rekap penjualan harian ke tabel mart_daily_sales di PostgreSQL
    """
    # Menggunakan hostname 'postgres' karena sesama container di dalam Docker
    db_url = "postgresql://admin:password123@postgres:5432/ecommerce_db"
    engine = create_engine(db_url)

    # Menyimpan DataFrame ke tabel 'mart_daily_sales'
    # if_exists='replace' akan menimpa tabel lama dengan rekap harian terbaru saat batch dijalankan
    df.to_sql(
        name='mart_daily_sales',
        con=engine,
        if_exists='replace',
        index=False
    )

    print(f"✅ Berhasil mengekspor {len(df)} baris rekap harian ke tabel 'mart_daily_sales'!")