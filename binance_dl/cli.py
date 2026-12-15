"""Komut satırı arayüzü ve ana çalıştırma döngüsü."""

from __future__ import annotations

import argparse
import logging
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Callable

import httpx
from tqdm import tqdm

from .config import DEFAULT_SYMBOLS, FALLBACK_WEIGHT_LIMIT, MARKETS, TF_MS, USER_AGENT, Config
from .http import Fetcher
from .pipeline import Pipeline, full_months
from .ratelimiter import BlockedError, IPBannedError, RequestGate
from .sources import (
    fetch_exchange_info,
    fetch_vision_symbols,
    filter_vision_symbol_names,
    select_symbols,
)
from .state import State
from .storage import discover_symbols
from .validator import build_report, format_report

log = logging.getLogger("binance_dl")

EXIT_OK = 0
EXIT_ERRORS = 1
EXIT_STOPPED = 2  # ban veya engelleme: kasıtlı olarak durduruldu


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="binance_dl",
        description="Binance geçmiş mum verisini hız limitlerine uyarak indirir ve Parquet'e yazar.",
    )
    p.add_argument("--market", choices=list(MARKETS), default="um", help="um = USDⓈ-M futures (varsayılan), spot")
    p.add_argument("--symbols", nargs="+", default=None,
                   help=f"semboller; --all-symbols ile birlikte seçilen listeye eklenir (varsayılan: {' '.join(DEFAULT_SYMBOLS)})")
    p.add_argument("--all-symbols", action="store_true",
                   help="exchangeInfo'dan filtreye uyan tüm sembolleri indir (varsayılan: USDT perpetual)")
    p.add_argument("--quote", nargs="+", default=["USDT"], metavar="VARLIK",
                   help="--all-symbols için quote asset filtresi (varsayılan: USDT)")
    p.add_argument("--include-delisted", action="store_true",
                   help="--all-symbols ile: data.binance.vision'da aylık verisi olan delist sembolleri de ekle")
    p.add_argument("--tfs", nargs="+", default=["5m", "15m", "30m", "1h", "2h", "4h"], help=f"seçenekler: {' '.join(TF_MS)}")
    p.add_argument("--months", type=int, default=12, help="içinde bulunulan aydan önceki tam ay sayısı (varsayılan 12)")
    p.add_argument("--out", type=Path, default=Path("./data"), help="çıktı klasörü")
    p.add_argument("--concurrency", type=int, default=4, help="eşzamanlı indirme sayısı (varsayılan 4)")
    p.add_argument("--max-weight-ratio", type=float, default=0.5, help="REST ağırlık limitinin kullanılacak oranı (varsayılan 0.5)")
    p.add_argument("--no-current-month", action="store_true", help="içinde bulunulan ayı (günlük + REST kuyruk) atla")
    p.add_argument("--no-fill-gaps", action="store_true", help="REST ile boşluk doldurmayı atla")
    p.add_argument("--verify-only", action="store_true", help="indirme yapmadan mevcut dosyaları doğrula ve raporla")
    return p


def _setup_logging(out: Path) -> None:
    out.mkdir(parents=True, exist_ok=True)
    root = logging.getLogger("binance_dl")
    root.setLevel(logging.INFO)
    root.handlers.clear()
    fh = logging.FileHandler(out / "binance_dl.log", encoding="utf-8")
    fh.setLevel(logging.INFO)
    fh.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    ch = logging.StreamHandler(sys.stderr)
    ch.setLevel(logging.WARNING)
    ch.setFormatter(logging.Formatter("%(levelname)s: %(message)s"))
    root.addHandler(fh)
    root.addHandler(ch)


def _fmt_epoch(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def run(
    cfg: Config,
    *,
    transport: httpx.BaseTransport | None = None,
    today: date | None = None,
    now_ms: Callable[[], int] | None = None,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.time,
    polite: tuple[float, float] = (0.05, 0.25),
    show_progress: bool = True,
) -> int:
    cfg.validate()
    _setup_logging(cfg.out)
    state = State(cfg.out)

    if cfg.verify_only:
        if cfg.all_symbols:
            # Ağa çıkmadan: mevcut çıktı klasörlerinden sembolleri bul.
            cfg.symbols = discover_symbols(cfg.out, cfg.tfs) or cfg.symbols
        print(format_report(build_report(cfg.out, cfg.symbols, cfg.tfs, state)))
        return EXIT_OK

    remaining = state.remaining_ban_seconds()
    if remaining > 0:
        print(f"Önceki çalıştırmada IP banı alınmıştı. Ban en erken {_fmt_epoch(state.ban_until())} tarihinde biter "
              f"(~{remaining / 60:.0f} dk). Ban bitmeden istek göndermek banı uzatır, çıkılıyor.")
        return EXIT_STOPPED

    client = httpx.Client(
        headers={"User-Agent": USER_AGENT},
        timeout=httpx.Timeout(30.0, connect=15.0),
        follow_redirects=True,
        limits=httpx.Limits(max_connections=cfg.concurrency * 2),
        transport=transport,
    )
    gate = RequestGate(FALLBACK_WEIGHT_LIMIT, cfg.max_weight_ratio, clock=clock, sleep=sleep)
    fetcher = Fetcher(client, gate, polite=polite, sleep=sleep)
    pipe = Pipeline(cfg, fetcher, state, today=today, now_ms=now_ms)

    counts: Counter[str] = Counter()
    errors: list[str] = []
    try:
        # 1) Limitleri sunucudan oku (koda sabit sayı yazılmaz) ve sembolleri doğrula.
        symbol_infos = None
        try:
            limit, symbol_infos = fetch_exchange_info(fetcher, cfg.market)
            if limit:
                gate.set_limit(limit)
                log.info("REQUEST_WEIGHT limiti: %d/dk, kullanılacak bütçe: %d", limit, gate.budget)
            else:
                log.warning("exchangeInfo'da REQUEST_WEIGHT bulunamadı, muhafazakâr varsayılan: %d", FALLBACK_WEIGHT_LIMIT)
            listed = {info.symbol for info in symbol_infos}
            unknown = [s for s in cfg.symbols if listed and s not in listed]
            if unknown:
                log.warning("Şu an listelenmeyen semboller (geçmiş veri yine de denenecek): %s", ", ".join(unknown))
        except (IPBannedError, BlockedError):
            raise
        except Exception as exc:  # exchangeInfo okunamazsa devam et, ama bütçe muhafazakâr kalır
            log.warning("exchangeInfo okunamadı (%s). Muhafazakâr limit kullanılıyor: %d/dk", exc, FALLBACK_WEIGHT_LIMIT)

        # 1b) --all-symbols: exchangeInfo + isteğe bağlı vision listesinden sembolleri çöz.
        if cfg.all_symbols:
            if symbol_infos is None:
                print("Hata: --all-symbols için exchangeInfo okunamadı; sembol listesi belirlenemedi.", file=sys.stderr)
                return EXIT_ERRORS
            chosen = set(select_symbols(symbol_infos, cfg.quotes, include_non_trading=cfg.include_delisted))
            log.info("exchangeInfo: %d sembol filtreye uydu (quote: %s)", len(chosen), ", ".join(cfg.quotes))
            if cfg.include_delisted:
                try:
                    vision_names = fetch_vision_symbols(fetcher, cfg.market)
                    extra = set(filter_vision_symbol_names(vision_names, cfg.quotes)) - chosen
                    chosen |= extra
                    log.info("Vision listesinden %d delist sembol eklendi", len(extra))
                except (IPBannedError, BlockedError):
                    raise
                except Exception as exc:
                    log.warning("Vision sembol listesi alınamadı (%s); delist semboller eklenmedi", exc)
            chosen |= {s.upper() for s in cfg.symbols}
            cfg.symbols = tuple(sorted(chosen))
            if not cfg.symbols:
                print("Hata: --all-symbols filtresine uyan sembol bulunamadı.", file=sys.stderr)
                return EXIT_ERRORS
            print(f"--all-symbols: {len(cfg.symbols)} sembol seçildi (quote: {', '.join(cfg.quotes)})")

        # 2) Görev listesi
        tasks: list[tuple] = []
        for symbol in cfg.symbols:
            for tf in cfg.tfs:
                for year, month in full_months(pipe.today, cfg.months):
                    tasks.append(("month", symbol, tf, year, month))
                if cfg.include_current_month:
                    tasks.append(("current", symbol, tf))

        def work(task: tuple) -> tuple[tuple, str]:
            if task[0] == "month":
                return task, pipe.run_month(*task[1:])
            return task, pipe.run_current(*task[1:])

        # 3) Paralel indirme
        with ThreadPoolExecutor(max_workers=cfg.concurrency) as pool:
            futures = {pool.submit(work, t): t for t in tasks}
            bar = tqdm(total=len(futures), unit="görev", disable=not show_progress)
            try:
                for fut in as_completed(futures):
                    try:
                        _task, status = fut.result()
                        counts[status] += 1
                    except (IPBannedError, BlockedError):
                        pool.shutdown(wait=False, cancel_futures=True)
                        raise
                    except Exception as exc:
                        counts["error"] += 1
                        errors.append(f"{futures[fut]}: {exc}")
                        log.error("Görev başarısız %s: %s", futures[fut], exc)
                    bar.update(1)
            finally:
                bar.close()

        # 4) Boşluk doldurma (sıralı, tek iş parçacığı)
        if cfg.fill_gaps:
            added, flagged = pipe.fill_gaps()
            log.info("Boşluk doldurma: %d satır eklendi, %d boşluk kalıcı olarak işaretlendi", added, flagged)

    except IPBannedError as exc:
        state.set_ban(exc.until_epoch)
        print(f"\nHTTP 418: IP banlandı. İlerleme kaydedildi. Ban en erken {_fmt_epoch(exc.until_epoch)} tarihinde biter. "
              "O zamana kadar çalıştırmayın; yeniden başlatınca kaldığı yerden devam eder.")
        return EXIT_STOPPED
    except BlockedError as exc:
        print(f"\nErişim engellendi: {exc}")
        return EXIT_STOPPED
    except KeyboardInterrupt:
        print("\nKesildi. Yazılmış dosyalar tutarlıdır (atomik yazım); yeniden çalıştırınca devam eder.")
        return 130
    finally:
        client.close()

    print(f"\nGörev özeti: {dict(counts)}")
    print(format_report(build_report(cfg.out, cfg.symbols, cfg.tfs, state)))
    if errors:
        print(f"\n{len(errors)} görev hata verdi (ayrıntı: {cfg.out / 'binance_dl.log'}):")
        for line in errors[:10]:
            print(" -", line)
        return EXIT_ERRORS
    return EXIT_OK


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.symbols:
        symbols = tuple(s.upper() for s in args.symbols)
    elif args.all_symbols:
        symbols = ()
    else:
        symbols = DEFAULT_SYMBOLS
    cfg = Config(
        market=MARKETS[args.market],
        symbols=symbols,
        tfs=tuple(args.tfs),
        out=args.out,
        months=args.months,
        concurrency=args.concurrency,
        max_weight_ratio=args.max_weight_ratio,
        include_current_month=not args.no_current_month,
        fill_gaps=not args.no_fill_gaps,
        verify_only=args.verify_only,
        all_symbols=args.all_symbols,
        quotes=tuple(q.upper() for q in args.quote),
        include_delisted=args.include_delisted,
    )
    try:
        return run(cfg)
    except ValueError as exc:
        print(f"Hata: {exc}", file=sys.stderr)
        return EXIT_ERRORS


if __name__ == "__main__":
    sys.exit(main())
