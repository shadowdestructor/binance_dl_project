"""İndirme iş akışı: aylık dosyalar, içinde bulunulan ay, REST kuyruk ve boşluk doldurma."""

from __future__ import annotations

import calendar
import logging
from datetime import date, datetime, timedelta, timezone
from typing import Callable

import polars as pl

from .config import TF_MS, Config
from .http import Fetcher
from .parser import parse_csv_bytes
from .sources import fetch_rest_klines, fetch_vision_csv, vision_url
from .state import State
from .storage import is_valid, load_series, part_path, read_existing, upsert
from .validator import find_gaps

log = logging.getLogger("binance_dl.pipeline")


def full_months(today: date, n: int) -> list[tuple[int, int]]:
    """İçinde bulunulan aydan ÖNCEKİ son n tam ay (eskiden yeniye)."""
    idx = today.year * 12 + (today.month - 1)
    return [((idx - i) // 12, (idx - i) % 12 + 1) for i in range(n, 0, -1)]


def month_bounds_ms(year: int, month: int) -> tuple[int, int]:
    """[başlangıç, bitiş) epoch-ms (UTC)."""
    start = datetime(year, month, 1, tzinfo=timezone.utc)
    ny, nm = (year + 1, 1) if month == 12 else (year, month + 1)
    end = datetime(ny, nm, 1, tzinfo=timezone.utc)
    return int(start.timestamp() * 1000), int(end.timestamp() * 1000)


class Pipeline:
    def __init__(
        self,
        cfg: Config,
        fetcher: Fetcher,
        state: State,
        *,
        today: date | None = None,
        now_ms: Callable[[], int] | None = None,
    ) -> None:
        self.cfg = cfg
        self.fetcher = fetcher
        self.state = state
        self.today = today or datetime.now(timezone.utc).date()
        self._now_ms = now_ms or (lambda: int(datetime.now(timezone.utc).timestamp() * 1000))

    # --- yardımcılar ---------------------------------------------------
    def _is_recent_month(self, year: int, month: int) -> bool:
        """İçinde bulunulan ay veya bir önceki ay: aylık zip henüz yayınlanmamış olabilir."""
        return year * 12 + month >= self.today.year * 12 + self.today.month - 1

    def _last_ts_ms(self, symbol: str, tf: str, year: int, month: int) -> int | None:
        existing = read_existing(part_path(self.cfg.out, tf, symbol, year, month))
        if existing is None or existing.is_empty():
            return None
        return int(existing["timestamp"].dt.epoch("ms").max())

    # --- aylık dosya ---------------------------------------------------
    def run_month(self, symbol: str, tf: str, year: int, month: int) -> str:
        key = State.month_key(symbol, tf, year, month)
        path = part_path(self.cfg.out, tf, symbol, year, month)
        status = self.state.month_status(key)
        if status == "ok" and is_valid(path):
            return "skipped"
        if status == "missing":
            return "skipped"

        url = vision_url(self.cfg.market, symbol, tf, f"{year:04d}-{month:02d}", daily=False)
        csv = fetch_vision_csv(self.fetcher, url)
        if csv is None:
            if self._is_recent_month(year, month):
                # Aylık zip henüz yok: günlük dosyalar + REST ile tamamla. Bir sonraki çalıştırmada tekrar denenir.
                added = self.fill_month_from_daily(symbol, tf, year, month)
                added += self.rest_fill(symbol, tf, year, month)
                return "partial" if added else "skipped"
            self.state.set_month(key, "missing")
            log.info("Aylık dosya yok (sembol o tarihte listelenmemiş olabilir): %s", url)
            return "missing"

        df = parse_csv_bytes(csv, symbol)
        start_ms, end_ms = month_bounds_ms(year, month)
        df = df.filter(pl.col("timestamp").dt.epoch("ms").is_between(start_ms, end_ms - 1))
        upsert(self.cfg.out, tf, symbol, df)
        self.state.set_month(key, "ok")
        return "ok"

    # --- günlük dosyalar ve REST kuyruk -------------------------------
    def fill_month_from_daily(self, symbol: str, tf: str, year: int, month: int) -> int:
        """Ayın eksik günlerini günlük zip'lerden tamamlar (kaldığı yerden devam eder)."""
        tf_ms = TF_MS[tf]
        first_day = date(year, month, 1)
        last_of_month = date(year, month, calendar.monthrange(year, month)[1])
        last_day = min(self.today - timedelta(days=1), last_of_month)  # günlük dosya ertesi gün yüklenir

        last_ms = self._last_ts_ms(symbol, tf, year, month)
        start_day = first_day
        if last_ms is not None:
            next_day = datetime.fromtimestamp((last_ms + tf_ms) / 1000, tz=timezone.utc).date()
            start_day = max(first_day, next_day)

        added = 0
        day = start_day
        while day <= last_day:
            url = vision_url(self.cfg.market, symbol, tf, day.isoformat(), daily=True)
            csv = fetch_vision_csv(self.fetcher, url)
            if csv is None:
                break  # sonraki günler de yoktur
            added += upsert(self.cfg.out, tf, symbol, parse_csv_bytes(csv, symbol))
            day += timedelta(days=1)
        return added

    def rest_fill(self, symbol: str, tf: str, year: int, month: int) -> int:
        """Ayın son bilinen mumundan, KAPANMIŞ son muma kadar olan kısmı REST ile çeker."""
        tf_ms = TF_MS[tf]
        month_start, month_end = month_bounds_ms(year, month)
        last_ms = self._last_ts_ms(symbol, tf, year, month)
        start_ms = month_start if last_ms is None else last_ms + tf_ms
        cutoff = (self._now_ms() // tf_ms) * tf_ms  # henüz açık olan mumun açılış zamanı
        end_ms = min(month_end, cutoff) - 1  # yalnızca kapanmış mumlar
        if start_ms > end_ms:
            return 0
        df, _pages, _trunc = fetch_rest_klines(
            self.fetcher, self.cfg.market, symbol, tf, start_ms, end_ms, max_pages=self.cfg.max_gap_pages * 10
        )
        return upsert(self.cfg.out, tf, symbol, df)

    def run_current(self, symbol: str, tf: str) -> str:
        year, month = self.today.year, self.today.month
        added = self.fill_month_from_daily(symbol, tf, year, month)
        added += self.rest_fill(symbol, tf, year, month)
        return "updated" if added else "skipped"

    # --- boşluk doldurma ----------------------------------------------
    def fill_gaps(self) -> tuple[int, int]:
        """Boşlukları REST ile doldurmayı dener. Döndürür: (eklenen satır, kalıcı olarak işaretlenen boşluk)."""
        budget = self.cfg.max_gap_requests
        total_added = 0
        total_flagged = 0

        def covered(g: tuple[int, int], ranges: list[tuple[int, int]]) -> bool:
            return any(r[0] <= g[0] and g[1] <= r[1] for r in ranges)

        for symbol in self.cfg.symbols:
            for tf in self.cfg.tfs:
                tf_ms = TF_MS[tf]
                df = load_series(self.cfg.out, tf, symbol)
                if df.is_empty():
                    continue
                gaps = find_gaps(df["timestamp"].dt.epoch("ms"), tf_ms)
                known = self.state.unfillable(symbol, tf)
                todo = [g for g in gaps if not covered(g, known)]
                if not todo:
                    continue

                attempted: list[tuple[int, int]] = []
                truncated_any = False
                for gs, ge in todo:
                    if budget <= 0:
                        log.warning("Boşluk doldurma istek bütçesi bitti (%d).", self.cfg.max_gap_requests)
                        break
                    got, pages, truncated = fetch_rest_klines(
                        self.fetcher, self.cfg.market, symbol, tf, gs, ge, max_pages=min(budget, self.cfg.max_gap_pages)
                    )
                    budget -= max(1, pages)
                    total_added += upsert(self.cfg.out, tf, symbol, got)
                    attempted.append((gs, ge))
                    truncated_any = truncated_any or truncated

                if attempted and not truncated_any:
                    df2 = load_series(self.cfg.out, tf, symbol)
                    remaining = find_gaps(df2["timestamp"].dt.epoch("ms"), tf_ms)
                    for g in remaining:
                        if covered(g, attempted) and not covered(g, known):
                            self.state.add_unfillable(symbol, tf, g[0], g[1])
                            total_flagged += 1
        return total_added, total_flagged
