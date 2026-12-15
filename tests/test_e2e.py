"""Uçtan uca testler: sahte Binance sunucusuna karşı tam akış (ağ erişimi gerekmez)."""

import time
from datetime import date

import httpx
import polars as pl

from binance_dl.cli import EXIT_OK, EXIT_STOPPED, run
from binance_dl.config import MARKETS, Config
from binance_dl.state import State
from binance_dl.storage import load_series, part_path
from conftest import FakeBinance, FakeClock, ms

TODAY = date(2026, 12, 15)
NOW_MS = ms(2026, 12, 15, 10, 30)  # kapanmış son mum 09:00 (1h)
TF_MS_1H = 3_600_000
# Beklenen: Ekim 31*24 + Kasım 30*24 + Aralık (14 gün*24 + 10 saatlik REST kuyruk)
EXPECTED_ROWS = 31 * 24 + 30 * 24 + 14 * 24 + 10


def make_cfg(out, **kw) -> Config:
    base = dict(
        market=MARKETS["um"],
        symbols=("BTCUSDT",),
        tfs=("1h",),
        out=out,
        months=2,
        concurrency=2,
    )
    base.update(kw)
    return Config(**base)


def do_run(cfg, fake, *, clock=None, **kw):
    clock = clock or FakeClock()
    return run(
        cfg,
        transport=httpx.MockTransport(fake),
        today=TODAY,
        now_ms=lambda: NOW_MS,
        sleep=kw.pop("sleep", clock.sleep),
        clock=kw.pop("clock_fn", clock.time),
        polite=(0, 0),
        show_progress=False,
        **kw,
    )


def test_full_run_downloads_all_rows_and_layout(tmp_path, fake):
    cfg = make_cfg(tmp_path)
    assert do_run(cfg, fake) == EXIT_OK

    df = load_series(tmp_path, "1h", "BTCUSDT")
    assert df.height == EXPECTED_ROWS
    assert df["timestamp"].is_sorted()
    assert df["timestamp"].n_unique() == df.height
    for y, m in [(2026, 10), (2026, 11), (2026, 12)]:
        assert part_path(tmp_path, "1h", "BTCUSDT", y, m).is_file()
    # Binance sınırları: sadece kapanmış mumlar, ilk bar Ekim 1, son bar Aralık 15 09:00
    ts = df["timestamp"].dt.epoch("ms")
    assert ts.min() == ms(2026, 10, 1)
    assert ts.max() == ms(2026, 12, 15, 9)


def test_second_run_downloads_nothing(tmp_path, fake):
    cfg = make_cfg(tmp_path)
    do_run(cfg, fake)
    fake.requests.clear()
    assert do_run(cfg, fake) == EXIT_OK
    assert fake.count("data.binance.vision") == 0
    assert fake.count("fapi.binance.com", "/klines") == 0
    assert fake.count("fapi.binance.com", "exchangeInfo") == 1
    assert load_series(tmp_path, "1h", "BTCUSDT").height == EXPECTED_ROWS


def test_microsecond_and_header_daily_files(tmp_path, fake):
    fake.daily_micro_header = True
    cfg = make_cfg(tmp_path)
    assert do_run(cfg, fake) == EXIT_OK
    df = load_series(tmp_path, "1h", "BTCUSDT")
    assert df.height == EXPECTED_ROWS
    assert df["timestamp"].dt.epoch("ms").max() == ms(2026, 12, 15, 9)


def test_deleted_or_corrupt_files_are_redownloaded(tmp_path, fake):
    cfg = make_cfg(tmp_path)
    do_run(cfg, fake)
    part_path(tmp_path, "1h", "BTCUSDT", 2026, 11).unlink()
    part_path(tmp_path, "1h", "BTCUSDT", 2026, 10).write_bytes(b"bozuk veri")
    (part_path(tmp_path, "1h", "BTCUSDT", 2026, 10).parent / "2026-09.parquet.tmp").write_bytes(b"yarim")
    assert do_run(cfg, fake) == EXIT_OK
    assert load_series(tmp_path, "1h", "BTCUSDT").height == EXPECTED_ROWS


def test_no_tmp_files_left_behind(tmp_path, fake):
    do_run(make_cfg(tmp_path), fake)
    assert list(tmp_path.rglob("*.tmp")) == []


def test_gaps_are_filled_via_rest_and_unfillable_gaps_are_remembered(tmp_path, fake):
    gap_fillable = [ms(2026, 10, 10, h) for h in (5, 6, 7)]
    gap_permanent = ms(2026, 11, 5, 3)  # borsa bakım boşluğu: REST'te de yok
    fake.omit_monthly = set(gap_fillable) | {gap_permanent}
    fake.omit_rest = {gap_permanent}
    cfg = make_cfg(tmp_path)
    assert do_run(cfg, fake) == EXIT_OK

    df = load_series(tmp_path, "1h", "BTCUSDT")
    assert df.height == EXPECTED_ROWS - 1  # sadece kalıcı boşluk eksik
    have = set(df["timestamp"].dt.epoch("ms").to_list())
    assert all(t in have for t in gap_fillable)
    assert gap_permanent not in have
    assert State(tmp_path).unfillable("BTCUSDT", "1h") == [(gap_permanent, gap_permanent)]

    fake.requests.clear()
    do_run(cfg, fake)
    assert fake.count("fapi.binance.com", "/klines") == 0, "kalıcı boşluk için tekrar istek atılmamalı"


def test_429_on_rest_waits_retry_after_and_completes(tmp_path, fake):
    fake.klines_429_first = 7
    clock = FakeClock()
    cfg = make_cfg(tmp_path)
    assert do_run(cfg, fake, clock=clock) == EXIT_OK
    assert any(s >= 7 for s in clock.sleeps), "Retry-After kadar beklenmeli"
    assert load_series(tmp_path, "1h", "BTCUSDT").height == EXPECTED_ROWS


def test_418_stops_everything_persists_ban_and_next_run_refuses(tmp_path, fake, capsys):
    fake.vision_status = 418
    cfg = make_cfg(tmp_path)
    # Gerçek saat: ban süresi state dosyasında gerçek zamana göre değerlendirilir.
    code = do_run(cfg, fake, clock_fn=time.time, sleep=lambda s: None)
    assert code == EXIT_STOPPED
    assert "418" in capsys.readouterr().out
    assert State(tmp_path).remaining_ban_seconds() > 3000

    fake.vision_status = None
    fake.requests.clear()
    assert do_run(cfg, fake, clock_fn=time.time, sleep=lambda s: None) == EXIT_STOPPED
    assert fake.requests == [], "ban sürerken hiç istek gönderilmemeli"


def test_months_before_listing_are_marked_missing_and_not_retried(tmp_path):
    fake = FakeBinance(listing_ms=ms(2026, 11, 10))
    cfg = make_cfg(tmp_path)
    assert do_run(cfg, fake) == EXIT_OK
    assert not part_path(tmp_path, "1h", "BTCUSDT", 2026, 10).exists()
    df = load_series(tmp_path, "1h", "BTCUSDT")
    assert df["timestamp"].dt.epoch("ms").min() == ms(2026, 11, 10)

    fake.requests.clear()
    do_run(cfg, fake)
    assert not any("2026-10" in r.url.path for r in fake.requests)


def test_previous_month_without_monthly_zip_falls_back_to_daily(tmp_path, fake):
    fake.available_monthly = {"2026-10"}  # Kasım aylık zip'i henüz yayınlanmamış
    cfg = make_cfg(tmp_path)
    assert do_run(cfg, fake) == EXIT_OK
    assert load_series(tmp_path, "1h", "BTCUSDT").height == EXPECTED_ROWS
    assert fake.count("data.binance.vision", "/daily/") > 0

    # Aylık zip yayınlanınca ay aylık dosyayla doğrulanır
    fake.available_monthly = None
    do_run(cfg, fake)
    assert State(tmp_path).month_status("BTCUSDT|1h|2026-11") == "ok"
    assert load_series(tmp_path, "1h", "BTCUSDT").height == EXPECTED_ROWS


def test_multiple_symbols_and_timeframes(tmp_path, fake):
    cfg = make_cfg(tmp_path, symbols=("BTCUSDT", "ETHUSDT"), tfs=("1h", "4h"), concurrency=4)
    assert do_run(cfg, fake) == EXIT_OK
    for sym in cfg.symbols:
        assert load_series(tmp_path, "1h", sym).height == EXPECTED_ROWS
        h4 = load_series(tmp_path, "4h", sym)
        assert h4.height == (31 + 30 + 14) * 6 + 2  # Aralık 15: 00:00 ve 04:00 mumları (08:00 henüz açık)
        assert (h4["timestamp"].dt.epoch("ms") % (4 * TF_MS_1H) == 0).all()


def test_verify_only_prints_report_without_network(tmp_path, fake, capsys):
    cfg = make_cfg(tmp_path)
    do_run(cfg, fake)
    capsys.readouterr()
    fake.requests.clear()
    vcfg = make_cfg(tmp_path, verify_only=True)
    assert do_run(vcfg, fake) == EXIT_OK
    out = capsys.readouterr().out
    assert "BTCUSDT" in out and "OK" in out
    assert fake.requests == []


def test_output_is_readable_by_duckdb_with_expected_schema(tmp_path, fake):
    import duckdb

    do_run(make_cfg(tmp_path), fake)
    con = duckdb.connect()
    glob = str(tmp_path / "tf=1h" / "symbol=BTCUSDT" / "*.parquet")
    n = con.execute(f"SELECT count(*) FROM read_parquet('{glob}')").fetchone()[0]
    assert n == EXPECTED_ROWS
    expected = ["symbol", "timestamp", "open", "high", "low", "close", "volume", "taker_buy", "quote_volume", "trades"]
    # hive_partitioning kapalıyken dosya şeması birebir
    cols = [r[0] for r in con.execute(
        f"DESCRIBE SELECT * FROM read_parquet('{glob}', hive_partitioning=false)").fetchall()]
    assert cols == expected
    # Varsayılan: DuckDB klasör adlarından 'tf' bölümünü otomatik ekler; 'symbol' dosyada olduğu için çoğalmaz
    auto = [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{glob}')").fetchall()]
    assert auto[:10] == expected and auto[10:] == ["tf"]
    # delta = 2*taker_buy - volume hesaplanabilmeli
    d = con.execute(f"SELECT sum(2*taker_buy - volume) FROM read_parquet('{glob}')").fetchone()[0]
    assert d is not None
