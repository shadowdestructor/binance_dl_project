"""Binance kline verisini (CSV / REST JSON) sabit şemaya çevirir."""

from __future__ import annotations

import io
from typing import Sequence

import polars as pl

# Binance kline sütunları (sırayla).
RAW_COLUMNS = [
    "open_time",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "close_time",
    "quote_volume",
    "trades",
    "taker_buy",
    "taker_buy_quote",
    "ignore",
]

# Çıktı şeması (tam olarak bu sütunlar, bu sırayla).
COLUMNS = [
    "symbol",
    "timestamp",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "taker_buy",
    "quote_volume",
    "trades",
]

# 16 haneli epoch (mikrosaniye) ile 13 haneli (milisaniye) ayırt etmek için eşik.
_MICROSECOND_THRESHOLD = 10**15


class ParseError(ValueError):
    pass


def empty_frame() -> pl.DataFrame:
    return pl.DataFrame(
        schema={
            "symbol": pl.String,
            "timestamp": pl.Datetime("ms", "UTC"),
            "open": pl.Float64,
            "high": pl.Float64,
            "low": pl.Float64,
            "close": pl.Float64,
            "volume": pl.Float64,
            "taker_buy": pl.Float64,
            "quote_volume": pl.Float64,
            "trades": pl.Int64,
        }
    )


def _finalize(raw: pl.DataFrame, symbol: str) -> pl.DataFrame:
    """Tüm sütunları String olan ham tabloyu hedef şemaya dönüştürür."""
    if raw.width < 10:
        raise ParseError(f"Beklenen en az 10 sütun, bulunan {raw.width}")
    raw = raw.rename({old: new for old, new in zip(raw.columns, RAW_COLUMNS)})

    open_time = pl.col("open_time").cast(pl.Int64, strict=True)
    ms = pl.when(open_time >= _MICROSECOND_THRESHOLD).then(open_time // 1000).otherwise(open_time)

    try:
        df = raw.select(
            pl.lit(symbol).alias("symbol"),
            pl.from_epoch(ms, time_unit="ms").dt.replace_time_zone("UTC").alias("timestamp"),
            pl.col("open").cast(pl.Float64, strict=True),
            pl.col("high").cast(pl.Float64, strict=True),
            pl.col("low").cast(pl.Float64, strict=True),
            pl.col("close").cast(pl.Float64, strict=True),
            pl.col("volume").cast(pl.Float64, strict=True),
            pl.col("taker_buy").cast(pl.Float64, strict=True),
            pl.col("quote_volume").cast(pl.Float64, strict=True),
            pl.col("trades").cast(pl.Int64, strict=True),
        )
    except pl.exceptions.PolarsError as exc:
        raise ParseError(f"Sayısal dönüşüm hatası: {exc}") from exc

    return df.drop_nulls("timestamp")


def parse_csv_bytes(data: bytes, symbol: str) -> pl.DataFrame:
    """Binance CSV'sini ayrıştırır. Başlık satırı varsa atlar; ms ve µs zaman damgalarını destekler."""
    if not data.strip():
        return empty_frame()
    first_line = data.split(b"\n", 1)[0]
    first_field = first_line.split(b",", 1)[0].strip().strip(b'"')
    has_header = not first_field.isdigit()
    try:
        raw = pl.read_csv(io.BytesIO(data), has_header=has_header, infer_schema=False)
    except pl.exceptions.PolarsError as exc:
        raise ParseError(f"CSV okunamadı: {exc}") from exc
    return _finalize(raw, symbol)


def parse_rest_rows(rows: Sequence[Sequence], symbol: str) -> pl.DataFrame:
    """REST /klines JSON satırlarını (liste listesi) ayrıştırır."""
    if not rows:
        return empty_frame()
    width = min(len(r) for r in rows)
    if width < 10:
        raise ParseError(f"REST satırlarında beklenen en az 10 alan, bulunan {width}")
    columns = {RAW_COLUMNS[i]: [str(r[i]) for r in rows] for i in range(min(width, len(RAW_COLUMNS)))}
    return _finalize(pl.DataFrame(columns), symbol)
