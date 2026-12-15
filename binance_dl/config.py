"""Sabitler ve yapılandırma."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

# Zaman dilimi -> milisaniye. Binance mumları UTC epoch'a hizalıdır.
TF_MS: dict[str, int] = {
    "1m": 60_000,
    "3m": 180_000,
    "5m": 300_000,
    "15m": 900_000,
    "30m": 1_800_000,
    "1h": 3_600_000,
    "2h": 7_200_000,
    "4h": 14_400_000,
    "6h": 21_600_000,
    "8h": 28_800_000,
    "12h": 43_200_000,
    "1d": 86_400_000,
}

VISION_BASE = "https://data.binance.vision"
# S3 XML listeleme ucu (delist olmuş sembolleri bulmak için).
VISION_S3_BASE = "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision"
USER_AGENT = "binance-dl/1.0 (personal research; polite downloader)"

DEFAULT_SYMBOLS: tuple[str, ...] = ("BTCUSDT", "ETHUSDT")

# exchangeInfo okunamazsa kullanılacak muhafazakâr varsayılan (dakikalık ağırlık).
FALLBACK_WEIGHT_LIMIT = 1200

# REST klines isteği için ön ağırlık tahmini. limit=1000 için en kötü durumu varsayıyoruz;
# gerçek değer her yanıttaki X-MBX-USED-WEIGHT-1M başlığından okunup düzeltilir.
REST_KLINES_WEIGHT_ESTIMATE = 5
# exchangeInfo ağırlığı piyasaya göre değişir, güvenli tarafta kalmak için yüksek tutulur.
EXCHANGE_INFO_WEIGHT_ESTIMATE = 20


@dataclass(frozen=True)
class Market:
    name: str
    vision_prefix: str
    rest_base: str
    klines_path: str
    info_path: str


MARKETS: dict[str, Market] = {
    "um": Market(
        name="um",
        vision_prefix="futures/um",
        rest_base="https://fapi.binance.com",
        klines_path="/fapi/v1/klines",
        info_path="/fapi/v1/exchangeInfo",
    ),
    "spot": Market(
        name="spot",
        vision_prefix="spot",
        rest_base="https://api.binance.com",
        klines_path="/api/v3/klines",
        info_path="/api/v3/exchangeInfo",
    ),
}


@dataclass
class Config:
    market: Market
    symbols: tuple[str, ...]
    tfs: tuple[str, ...]
    out: Path
    months: int = 12
    concurrency: int = 4
    max_weight_ratio: float = 0.5
    include_current_month: bool = True
    fill_gaps: bool = True
    verify_only: bool = False
    max_gap_pages: int = 10
    max_gap_requests: int = 200
    all_symbols: bool = False
    quotes: tuple[str, ...] = ("USDT",)
    include_delisted: bool = False

    def validate(self) -> None:
        for tf in self.tfs:
            if tf not in TF_MS:
                raise ValueError(f"Desteklenmeyen zaman dilimi: {tf}. Seçenekler: {', '.join(TF_MS)}")
        if not 0 < self.max_weight_ratio <= 1:
            raise ValueError("--max-weight-ratio 0 ile 1 arasında olmalı")
        if self.concurrency < 1:
            raise ValueError("--concurrency en az 1 olmalı")
        if self.months < 1:
            raise ValueError("--months en az 1 olmalı")
        if not self.quotes:
            raise ValueError("--quote en az bir varlık içermeli")
        if self.include_delisted and not self.all_symbols:
            raise ValueError("--include-delisted yalnızca --all-symbols ile kullanılabilir")
        if not self.all_symbols and not self.symbols:
            raise ValueError("En az bir sembol gerekli")
