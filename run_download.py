"""Tüm USDT perpetual futures verisini indirir (delist olanlar dahil).

Çalıştırmak için proje kökünden:

    .venv/bin/python run_download.py

Ayarları aşağıdaki Config alanlarından değiştirebilirsin.
"""

from pathlib import Path

from binance_dl.cli import run
from binance_dl.config import MARKETS, Config

CFG = Config(
    market=MARKETS["um"],              # USDⓈ-M futures
    symbols=(),                        # --all-symbols kullanılacağı için boş
    tfs=("1m","5m","15m","30m","1h","2h","4h","6h","8h","12h","1d"),  # indirilecek zaman dilimleri
    out=Path(__file__).resolve().parent.parent / "data" / "history",
    months=96,                         # son 36 tam ay + içinde bulunulan ay (3 yıl)
    concurrency=16,                    # aynı anda kaç indirme görevinin paralel çalışacağını belirler 
    max_weight_ratio=1,                # Binance API rate limitini aşmamak için kullanılacak maksimum ağırlık oranı (1 = %100, 0.5 = %50)
    all_symbols=True,
    quotes=("USDT",),
    include_delisted=True,             # delist olmuş sembolleri de ekle
)

if __name__ == "__main__":
    raise SystemExit(run(CFG))
