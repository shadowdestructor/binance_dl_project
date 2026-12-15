"""Doğrulama: boşluklar, hizalama, OHLC tutarlılığı ve özet rapor."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

import polars as pl

from .config import TF_MS
from .state import State
from .storage import load_series


def find_gaps(ts_ms: pl.Series, tf_ms: int) -> list[tuple[int, int]]:
    """Sıralı epoch-ms serisinde eksik mum aralıklarını [başlangıç, bitiş] (dahil) olarak döndürür."""
    if ts_ms.len() < 2:
        return []
    diffs = ts_ms.diff()
    idx = (diffs > tf_ms).arg_true().to_list()
    gaps: list[tuple[int, int]] = []
    for i in idx:
        prev = int(ts_ms[i - 1])
        nxt = int(ts_ms[i])
        gaps.append((prev + tf_ms, nxt - tf_ms))
    return gaps


def count_ohlc_violations(df: pl.DataFrame) -> int:
    bad = (
        (pl.col("high") < pl.col("low"))
        | (pl.col("high") < pl.col("open"))
        | (pl.col("high") < pl.col("close"))
        | (pl.col("low") > pl.col("open"))
        | (pl.col("low") > pl.col("close"))
    )
    return int(df.select(bad.sum()).item())


def count_misaligned(ts_ms: pl.Series, tf_ms: int) -> int:
    return int((ts_ms % tf_ms != 0).sum())


@dataclass
class SeriesReport:
    symbol: str
    tf: str
    rows: int
    first: str
    last: str
    expected: int
    missing: int
    permanent_gaps: int
    misaligned: int
    ohlc_bad: int
    status: str


def _fmt(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")


def build_report(out, symbols, tfs, state: State) -> list[SeriesReport]:
    reports: list[SeriesReport] = []
    for symbol in symbols:
        for tf in tfs:
            tf_ms = TF_MS[tf]
            df = load_series(out, tf, symbol)
            if df.is_empty():
                reports.append(SeriesReport(symbol, tf, 0, "-", "-", 0, 0, 0, 0, 0, "VERİ YOK"))
                continue
            ts = df["timestamp"].dt.epoch("ms")
            first, last = int(ts.min()), int(ts.max())
            expected = (last - first) // tf_ms + 1
            missing = expected - df.height
            gaps = find_gaps(ts, tf_ms)
            unfill = state.unfillable(symbol, tf)
            permanent = sum(1 for g in gaps if any(u[0] <= g[0] and g[1] <= u[1] for u in unfill))
            misaligned = count_misaligned(ts, tf_ms)
            bad = count_ohlc_violations(df)
            if misaligned or bad:
                status = "UYARI"
            elif missing and permanent < len(gaps):
                status = "BOŞLUK"
            elif missing:
                status = "OK (borsa boşluğu)"
            else:
                status = "OK"
            reports.append(
                SeriesReport(symbol, tf, df.height, _fmt(first), _fmt(last), expected, missing, permanent, misaligned, bad, status)
            )
    return reports


def format_report(reports: list[SeriesReport]) -> str:
    header = f"{'SEMBOL':<12}{'TF':<5}{'SATIR':>9}{'BEKLENEN':>10}{'EKSİK':>7}{'HİZASIZ':>9}{'OHLC':>6}  {'İLK (UTC)':<17}{'SON (UTC)':<17}DURUM"
    lines = [header, "-" * len(header)]
    for r in reports:
        lines.append(
            f"{r.symbol:<12}{r.tf:<5}{r.rows:>9,}{r.expected:>10,}{r.missing:>7,}{r.misaligned:>9,}{r.ohlc_bad:>6,}  {r.first:<17}{r.last:<17}{r.status}"
        )
    return "\n".join(lines)
