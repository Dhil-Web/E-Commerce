import pandas as pd

if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import transformer

@transformer
def transform_daily_sales(df: pd.DataFrame, *args, **kwargs):
    """
    Membersihkan tipe data, menghitung profit kotor (Gross Profit),
    dan merekap hasil penjualan per tanggal dan per produk.
    """
    # Pastikan tipe data angka & tanggal sesuai agar tidak error saat agregasi
    df['total_amount'] = pd.to_numeric(df['total_amount'])
    df['cogs'] = pd.to_numeric(df['cogs'])
    df['created_at'] = pd.to_datetime(df['created_at'])

    # 1. Hitung keuntungan bersih per transaksi (Omzet - Harga Modal)
    df['gross_profit'] = df['total_amount'] - df['cogs']

    # 2. Ekstrak tanggal saja (tanpa jam) untuk pengelompokan harian
    df['order_date'] = df['created_at'].dt.date

    # 3. Agregasi / Rekapitulasi Harian per Produk
    daily_summary = df.groupby(['order_date', 'product_id'], as_index=False).agg(
        total_orders=('order_id', 'count'),
        total_qty_sold=('quantity', 'sum'),
        net_revenue=('total_amount', 'sum'),
        total_cogs=('cogs', 'sum'),
        net_profit=('gross_profit', 'sum')
    )

    # 4. Hitung persentase margin keuntungan (%)
    daily_summary['profit_margin_pct'] = (
        (daily_summary['net_profit'] / daily_summary['net_revenue']) * 100
    ).round(2)

    print(f"⚙️ Transformasi selesai: menghasilkan {len(daily_summary)} baris ringkasan harian.")
    return daily_summary