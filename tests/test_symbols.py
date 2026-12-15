"""Sembol seçimi: exchangeInfo filtreleri, vision listesi ve --all-symbols akışı."""

from datetime import date

import httpx
import pytest

from binance_dl.cli import EXIT_OK, run
from binance_dl.config import MARKETS, Config
from binance_dl.http import Fetcher
from binance_dl.ratelimiter import RequestGate
from binance_dl.sources import (
    SymbolInfo,
    fetch_vision_symbols,
    filter_vision_symbol_names,
    parse_vision_listing,
    select_symbols,
)
from binance_dl.storage import part_path
from conftest import FakeBinance, FakeClock, ms

TODAY = date(2026, 12, 15)
NOW_MS = ms(2026, 12, 15, 10, 30)


# ---------------- saf fonksiyonlar ----------------
def test_select_symbols_keeps_only_trading_usdt_perpetuals():
    infos = [
        SymbolInfo("BTCUSDT", "USDT", "PERPETUAL", "TRADING"),
        SymbolInfo("ETHUSDT", "USDT", "PERPETUAL", "BREAK"),
        SymbolInfo("BTCUSDC", "USDC", "PERPETUAL", "TRADING"),
        SymbolInfo("ETHUSDT_261225", "USDT", "CURRENT_QUARTER", "TRADING"),
        SymbolInfo("XRPUSDT", "USDT", "PERPETUAL", ""),  # durum alanı yok: kabul
    ]
    assert select_symbols(infos, ("USDT",)) == ["BTCUSDT", "XRPUSDT"]
    assert select_symbols(infos, ("USDT",), include_non_trading=True) == ["BTCUSDT", "ETHUSDT", "XRPUSDT"]
    assert select_symbols(infos, ("USDC",)) == ["BTCUSDC"]


def test_select_symbols_spot_has_no_contract_type_filter():
    infos = [
        SymbolInfo("BTCUSDT", "USDT", "", "TRADING"),
        SymbolInfo("BTCUSDC", "USDC", "", "TRADING"),
    ]
    assert select_symbols(infos, ("USDT",)) == ["BTCUSDT"]


def test_filter_vision_symbol_names_drops_delivery_contracts():
    names = ["BTCUSDT", "ETHUSDC", "OLDUSDT", "BTCUSDT_261225", "1000BONKUSDT"]
    assert filter_vision_symbol_names(names, ("USDT",)) == ["1000BONKUSDT", "BTCUSDT", "OLDUSDT"]


def test_parse_vision_listing_reads_namespaces_and_marker():
    xml = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        "<IsTruncated>true</IsTruncated>"
        "<NextMarker>data/futures/um/monthly/klines/BTCUSDT/</NextMarker>"
        "<CommonPrefixes><Prefix>data/futures/um/monthly/klines/AAUSDT/</Prefix></CommonPrefixes>"
        "<CommonPrefixes><Prefix>data/futures/um/monthly/klines/BTCUSDT/</Prefix></CommonPrefixes>"
        "</ListBucketResult>"
    )
    names, marker, truncated = parse_vision_listing(xml)
    assert names == ["AAUSDT", "BTCUSDT"]
    assert marker == "data/futures/um/monthly/klines/BTCUSDT/"
    assert truncated is True


def test_parse_vision_listing_last_page_has_no_marker():
    xml = (
        '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        "<IsTruncated>false</IsTruncated>"
        "<CommonPrefixes><Prefix>data/futures/um/monthly/klines/AAUSDT/</Prefix></CommonPrefixes>"
        "</ListBucketResult>"
    )
    names, marker, truncated = parse_vision_listing(xml)
    assert names == ["AAUSDT"]
    assert marker is None and truncated is False


def test_parse_vision_listing_rejects_broken_xml():
    from binance_dl.http import DownloadError

    with pytest.raises(DownloadError):
        parse_vision_listing("<not-xml")


# ---------------- vision sayfalama ----------------
def test_fetch_vision_symbols_follows_markers(fake):
    clock = FakeClock()
    fake.vision_symbols = ["AAUSDT", "BBUSDT", "CCUSDT", "DDUSDT", "EEUSDT"]
    gate = RequestGate(1000, 0.5, clock=clock.time, sleep=clock.sleep)
    client = httpx.Client(transport=httpx.MockTransport(fake))
    fetcher = Fetcher(client, gate, polite=(0, 0), sleep=clock.sleep)
    try:
        assert fetch_vision_symbols(fetcher, MARKETS["um"]) == fake.vision_symbols
    finally:
        client.close()
    listings = [r for r in fake.requests if r.url.host == "s3-ap-northeast-1.amazonaws.com"]
    assert len(listings) == 3  # 2'şer sembol sayfa -> 3 istek


# ---------------- uçtan uca --all-symbols ----------------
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


def do_run(cfg, fake):
    clock = FakeClock()
    return run(
        cfg,
        transport=httpx.MockTransport(fake),
        today=TODAY,
        now_ms=lambda: NOW_MS,
        sleep=clock.sleep,
        clock=clock.time,
        polite=(0, 0),
        show_progress=False,
    )


EXPECTED_ROWS = 31 * 24 + 30 * 24 + 14 * 24 + 10


def test_all_symbols_selects_usdt_perpetuals_only(tmp_path, fake):
    from binance_dl.storage import load_series

    cfg = make_cfg(tmp_path, symbols=(), all_symbols=True)
    assert do_run(cfg, fake) == EXIT_OK
    assert load_series(tmp_path, "1h", "BTCUSDT").height == EXPECTED_ROWS
    assert load_series(tmp_path, "1h", "ETHUSDT").height == EXPECTED_ROWS
    assert not part_path(tmp_path, "1h", "BTCUSDC", 2026, 10).exists()
    assert not part_path(tmp_path, "1h", "ETHUSDT_261225", 2026, 10).exists()


def test_all_symbols_respects_quote_filter(tmp_path, fake):
    from binance_dl.storage import load_series

    cfg = make_cfg(tmp_path, symbols=(), all_symbols=True, quotes=("USDC",))
    assert do_run(cfg, fake) == EXIT_OK
    assert load_series(tmp_path, "1h", "BTCUSDC").height == EXPECTED_ROWS
    assert not part_path(tmp_path, "1h", "BTCUSDT", 2026, 10).exists()


def test_explicit_symbols_are_added_to_all_symbols(tmp_path, fake):
    from binance_dl.storage import load_series

    cfg = make_cfg(tmp_path, symbols=("XRPUSDT",), all_symbols=True)
    assert do_run(cfg, fake) == EXIT_OK
    assert load_series(tmp_path, "1h", "XRPUSDT").height == EXPECTED_ROWS
    assert load_series(tmp_path, "1h", "BTCUSDT").height == EXPECTED_ROWS


def test_include_delisted_adds_vision_symbols(tmp_path, fake):
    fake.vision_symbols = ["OLDUSDT", "BTCUSDT", "BTCUSDC", "ETHUSDT_261225"]
    cfg = make_cfg(tmp_path, symbols=(), all_symbols=True, include_delisted=True)
    assert do_run(cfg, fake) == EXIT_OK
    assert part_path(tmp_path, "1h", "OLDUSDT", 2026, 10).is_file()
    assert not part_path(tmp_path, "1h", "BTCUSDC", 2026, 10).exists()
    assert not part_path(tmp_path, "1h", "ETHUSDT_261225", 2026, 10).exists()


def test_verify_only_all_symbols_uses_existing_output_without_network(tmp_path, fake, capsys):
    assert do_run(make_cfg(tmp_path), fake) == EXIT_OK
    capsys.readouterr()
    fake.requests.clear()
    vcfg = make_cfg(tmp_path, symbols=(), all_symbols=True, verify_only=True)
    assert do_run(vcfg, fake) == EXIT_OK
    out = capsys.readouterr().out
    assert "BTCUSDT" in out and "OK" in out
    assert fake.requests == []


def test_include_delisted_requires_all_symbols(tmp_path):
    cfg = make_cfg(tmp_path, include_delisted=True)
    with pytest.raises(ValueError, match="include-delisted"):
        cfg.validate()