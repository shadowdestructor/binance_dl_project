import httpx
import polars as pl
import pytest

from binance_dl.http import DownloadError, Fetcher
from binance_dl.ratelimiter import BlockedError, IPBannedError, RequestGate
from binance_dl.sources import ChecksumError, fetch_vision_csv
from binance_dl.validator import find_gaps
from conftest import FakeBinance, FakeClock


def make_fetcher(handler, clock: FakeClock, *, limit=1000, ratio=0.5, max_retries=3):
    gate = RequestGate(limit, ratio, clock=clock.time, sleep=clock.sleep)
    client = httpx.Client(transport=httpx.MockTransport(handler))
    fetcher = Fetcher(client, gate, polite=(0, 0), sleep=clock.sleep, max_retries=max_retries)
    return fetcher, gate


# ---------------- RequestGate ----------------
def test_budget_is_ratio_of_limit(clock):
    gate = RequestGate(2400, 0.5, clock=clock.time, sleep=clock.sleep)
    assert gate.budget == 1200


def test_acquire_waits_for_next_minute_when_budget_is_spent(clock):
    clock.t = 1_800_000_010.0  # dakikanın 10. saniyesi civarı
    gate = RequestGate(100, 0.5, clock=clock.time, sleep=clock.sleep)  # bütçe 50
    gate.acquire(20)
    gate.acquire(20)
    start_window = int(clock.t // 60)
    gate.acquire(20)  # 40 + 20 > 50 -> sonraki dakikaya kadar bekle
    assert int(clock.t // 60) == start_window + 1
    assert clock.sleeps, "bekleme yapılmalıydı"


def test_server_reported_weight_overrides_local_counter(clock):
    gate = RequestGate(100, 0.5, clock=clock.time, sleep=clock.sleep)  # bütçe 50
    gate.report_server_weight(48)  # sunucu: 48 kullanıldı
    window = int(clock.t // 60)
    gate.acquire(5)  # 48 + 5 > 50 -> beklemeli
    assert int(clock.t // 60) == window + 1


def test_gate_is_thread_safe_no_lost_updates():
    """8 iş parçacığı aynı kapıyı paylaşır; toplam harcama tam olarak sayılmalı."""
    import threading

    gate = RequestGate(1000, 1.0)  # gerçek saat; toplam 8*10*5=400 < 1000, hiç beklemez

    def worker():
        for _ in range(10):
            gate.acquire(5)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert gate._used == 400


def test_weight_larger_than_budget_is_rejected(clock):
    gate = RequestGate(10, 0.5, clock=clock.time, sleep=clock.sleep)
    with pytest.raises(ValueError):
        gate.acquire(6)


def test_hold_blocks_all_callers_until_expiry(clock):
    gate = RequestGate(1000, 0.5, clock=clock.time, sleep=clock.sleep)
    t0 = clock.t
    gate.hold(7)
    gate.wait_ready()
    assert clock.t - t0 == pytest.approx(7)


def test_ban_raises_for_every_subsequent_call(clock):
    gate = RequestGate(1000, 0.5, clock=clock.time, sleep=clock.sleep)
    gate.ban(120)
    with pytest.raises(IPBannedError):
        gate.acquire(1)
    with pytest.raises(IPBannedError):
        gate.wait_ready()


# ---------------- Fetcher ----------------
def test_429_waits_retry_after_then_succeeds(clock):
    calls = []

    def handler(request):
        calls.append(1)
        if len(calls) == 1:
            return httpx.Response(429, headers={"Retry-After": "7"})
        return httpx.Response(200, text="ok")

    fetcher, _ = make_fetcher(handler, clock)
    t0 = clock.t
    resp = fetcher.get("https://x.test/a")
    assert resp is not None and resp.text == "ok"
    assert len(calls) == 2
    assert clock.t - t0 >= 7, "Retry-After süresi beklenmeli"


def test_429_without_retry_after_waits_until_next_minute(clock):
    calls = []

    def handler(request):
        calls.append(1)
        return httpx.Response(429) if len(calls) == 1 else httpx.Response(200, text="ok")

    fetcher, _ = make_fetcher(handler, clock)
    window = int(clock.t // 60)
    fetcher.get("https://x.test/a")
    assert int(clock.t // 60) == window + 1


def test_418_stops_and_blocks_further_requests(clock):
    calls = []

    def handler(request):
        calls.append(1)
        return httpx.Response(418, headers={"Retry-After": "300"})

    fetcher, gate = make_fetcher(handler, clock)
    with pytest.raises(IPBannedError) as info:
        fetcher.get("https://x.test/a")
    assert info.value.until_epoch == pytest.approx(clock.t + 300, abs=1)
    n = len(calls)
    with pytest.raises(IPBannedError):
        fetcher.get("https://x.test/b")
    assert len(calls) == n, "ban sırasında yeni istek gönderilmemeli"


def test_404_returns_none_and_is_not_retried(clock):
    calls = []

    def handler(request):
        calls.append(1)
        return httpx.Response(404)

    fetcher, _ = make_fetcher(handler, clock)
    assert fetcher.get("https://x.test/a") is None
    assert len(calls) == 1


def test_5xx_retries_with_backoff_then_succeeds(clock):
    calls = []

    def handler(request):
        calls.append(1)
        return httpx.Response(503) if len(calls) < 3 else httpx.Response(200, text="ok")

    fetcher, _ = make_fetcher(handler, clock)
    assert fetcher.get("https://x.test/a").text == "ok"
    assert len(calls) == 3
    assert len([s for s in clock.sleeps if s > 0]) >= 2


def test_5xx_gives_up_after_max_retries(clock):
    fetcher, _ = make_fetcher(lambda r: httpx.Response(500), clock, max_retries=2)
    with pytest.raises(DownloadError):
        fetcher.get("https://x.test/a")


def test_403_retries_once_after_60s_then_blocks(clock):
    calls = []

    def handler(request):
        calls.append(1)
        return httpx.Response(403)

    fetcher, _ = make_fetcher(handler, clock)
    t0 = clock.t
    with pytest.raises(BlockedError):
        fetcher.get("https://x.test/a")
    assert len(calls) == 2
    assert clock.t - t0 >= 60


def test_451_blocks_immediately(clock):
    fetcher, _ = make_fetcher(lambda r: httpx.Response(451), clock)
    with pytest.raises(BlockedError):
        fetcher.get("https://x.test/a")


def test_network_errors_are_retried(clock):
    calls = []

    def handler(request):
        calls.append(1)
        if len(calls) < 3:
            raise httpx.ConnectTimeout("zaman aşımı")
        return httpx.Response(200, text="ok")

    fetcher, _ = make_fetcher(handler, clock)
    assert fetcher.get("https://x.test/a").text == "ok"
    assert len(calls) == 3


def test_used_weight_header_feeds_the_gate(clock):
    def handler(request):
        return httpx.Response(200, text="ok", headers={"X-MBX-USED-WEIGHT-1M": "49"})

    fetcher, gate = make_fetcher(handler, clock, limit=100, ratio=0.5)  # bütçe 50
    fetcher.get("https://x.test/a", weight=1)
    window = int(clock.t // 60)
    gate.acquire(5)  # sunucu 49 dedi -> sonraki dakikaya taşmalı
    assert int(clock.t // 60) == window + 1


# ---------------- Checksum ----------------
def test_checksum_mismatch_raises_after_retries(clock):
    fake = FakeBinance()
    fake.bad_checksum = True
    fetcher, _ = make_fetcher(fake, clock)
    url = "https://data.binance.vision/data/futures/um/monthly/klines/BTCUSDT/1h/BTCUSDT-1h-2026-10.zip"
    with pytest.raises(ChecksumError):
        fetch_vision_csv(fetcher, url)
    assert fake.count(contains=".zip") == 3 * 2  # 3 deneme x (zip + checksum)


def test_valid_checksum_returns_csv(clock):
    fake = FakeBinance()
    fetcher, _ = make_fetcher(fake, clock)
    url = "https://data.binance.vision/data/futures/um/monthly/klines/BTCUSDT/1h/BTCUSDT-1h-2026-10.zip"
    csv = fetch_vision_csv(fetcher, url)
    assert csv is not None and csv.count(b"\n") == 31 * 24


def test_missing_file_returns_none(clock):
    fake = FakeBinance(listing_ms=10**13)  # hiçbir mum yok -> 404
    fetcher, _ = make_fetcher(fake, clock)
    url = "https://data.binance.vision/data/futures/um/monthly/klines/BTCUSDT/1h/BTCUSDT-1h-2026-10.zip"
    assert fetch_vision_csv(fetcher, url) is None


# ---------------- Boşluk tespiti ----------------
def test_find_gaps():
    tf = 300_000
    ts = pl.Series([0, tf, 2 * tf, 5 * tf, 6 * tf, 9 * tf], dtype=pl.Int64)
    assert find_gaps(ts, tf) == [(3 * tf, 4 * tf), (7 * tf, 8 * tf)]
    assert find_gaps(pl.Series([0, tf, 2 * tf], dtype=pl.Int64), tf) == []
