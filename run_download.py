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
    tfs=("5m", "15m", "30m", "1h", "2h", "4h"),
    out=Path("./data"),
    months=12,                         # son 12 tam ay + içinde bulunulan ay
    concurrency=4,
    max_weight_ratio=0.5,
    all_symbols=True,
    quotes=("USDT",),
    include_delisted=True,             # delist olmuş sembolleri de ekle
)

if __name__ == "__main__":
    raise SystemExit(run(CFG))