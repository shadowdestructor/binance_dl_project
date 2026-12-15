"""Parquet okuma/yazma. Düzen: <out>/tf=<TF>/symbol=<SEMBOL>/<YYYY-MM>.parquet"""

from __future__ import annotations

import logging
import os
from pathlib import Path

import polars as pl

from .parser import COLUMNS, empty_frame

log = logging.getLogger("binance_dl.storage")


def part_path(out: Path, tf: str, symbol: str, year: int, month: int) -> Path:
    return out / f"tf={tf}" / f"symbol={symbol}" / f"{year:04d}-{month:02d}.parquet"


def series_dir(out: Path, tf: str, symbol: str) -> Path:
    return out / f"tf={tf}" / f"symbol={symbol}"


def atomic_write(df: pl.DataFrame, path: Path) -> None:
    """Önce .tmp'ye yaz, sonra yeniden adlandır: yarım kalan dosya bırakmaz."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    df.write_parquet(tmp, compression="zstd")
    os.replace(tmp, path)


def is_valid(path: Path) -> bool:
    """Dosya var, okunabilir ve şeması beklenenle aynı mı?"""
    if not path.is_file():
        return False
    try:
        return list(pl.read_parquet_schema(path).keys()) == COLUMNS
    except Exception:  # bozuk dosya
        return False


def read_existing(path: Path) -> pl.DataFrame | None:
    if not path.is_file():
        return None
    try:
        df = pl.read_parquet(path)
    except Exception as exc:
        log.warning("Bozuk Parquet, yok sayılıyor (%s): %s", path, exc)
        return None
    return df if list(df.columns) == COLUMNS else None


def upsert(out: Path, tf: str, symbol: str, df: pl.DataFrame) -> int:
    """Satırları aylık dosyalara birleştirir (timestamp'e göre tekilleştirir). Eklenen yeni satır sayısını döndürür."""
    if df.is_empty():
        return 0
    df = df.select(COLUMNS)
    added = 0
    df = df.with_columns(
        pl.col("timestamp").dt.year().alias("_y"),
        pl.col("timestamp").dt.month().alias("_m"),
    )
    for (year, month), part in df.group_by(["_y", "_m"], maintain_order=True):
        part = part.drop("_y", "_m")
        path = part_path(out, tf, symbol, int(year), int(month))
        old = read_existing(path)
        if old is None:
            merged = part
            old_height = 0
        else:
            merged = pl.concat([old, part]).unique(subset="timestamp", keep="last", maintain_order=True)
            old_height = old.height
        merged = merged.sort("timestamp")
        if merged.height == old_height and old is not None:
            # Yeni satır yok; yine de aynı zaman damgalı düzeltmeleri kaybetmemek için yazıyoruz.
            if merged.equals(old):
                continue
        atomic_write(merged, path)
        added += merged.height - old_height
    return added


def load_series(out: Path, tf: str, symbol: str) -> pl.DataFrame:
    """Bir sembol/TF'nin tüm aylık dosyalarını okuyup zamana göre sıralar."""
    directory = series_dir(out, tf, symbol)
    files = sorted(directory.glob("*.parquet")) if directory.is_dir() else []
    frames = [df for f in files if (df := read_existing(f)) is not None]
    if not frames:
        return empty_frame()
    return pl.concat(frames).unique(subset="timestamp", keep="last", maintain_order=True).sort("timestamp")


def discover_symbols(out: Path, tfs: tuple[str, ...]) -> tuple[str, ...]:
    """Çıktı klasörlerinde verisi bulunan sembolleri (ağa çıkmadan) listeler."""
    found: set[str] = set()
    for tf in tfs:
        base = out / f"tf={tf}"
        if not base.is_dir():
            continue
        for child in base.glob("symbol=*"):
            if child.is_dir():
                found.add(child.name.split("=", 1)[1])
    return tuple(sorted(found))
