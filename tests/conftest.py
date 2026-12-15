"""Test yardımcıları: sahte saat ve sahte Binance sunucusu (httpx.MockTransport)."""

from __future__ import annotations

import hashlib
import io
import re
import zipfile
from datetime import datetime, timezone

import httpx
import pytest

from binance_dl.config import TF_MS

UTC = timezone.utc


def ms(year, month, day, hour=0, minute=0) -> int:
    return int(datetime(year, month, day, hour, minute, tzinfo=UTC).timestamp() * 1000)


class FakeClock:
    """sleep() zamanı ilerletir: bekleme mantığı gerçek beklemeden test edilir."""

    def __init__(self, start: float = 1_800_000_000.0) -> None:
        self.t = start
        self.sleeps: list[float] = []

    def time(self) -> float:
        return self.t

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.t += seconds


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


def kline_row(open_time: int, tf_ms: int, *, micro: bool = False) -> list:
    """Geçerli OHLC üreten, deterministik 12 alanlı kline satırı."""
    k = open_time // tf_ms
    base = 100 + k % 10
    vol = 10 + k % 5
    ot = open_time * 1000 if micro else open_time
    return [
        ot,
        f"{base:.8f}",
        f"{base + 2:.8f}",
        f"{base - 1:.8f}",
        f"{base + 1:.8f}",
        f"{vol:.8f}",
        open_time + tf_ms - 1,
        f"{vol * base:.8f}",
        100 + k % 7,
        f"{vol / 2:.8f}",
        f"{vol * base / 2:.8f}",
        "0",
    ]


def to_csv(rows: list[list], *, header: bool = False) -> bytes:
    lines = []
    if header:
        lines.append(
            "open_time,open,high,low,close,volume,close_time,quote_volume,count,taker_buy_volume,taker_buy_quote_volume,ignore"
        )
    lines += [",".join(str(v) for v in r) for r in rows]
    return ("\n".join(lines) + "\n").encode()


def make_zip(csv_bytes: bytes, name: str = "data.csv") -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(name, csv_bytes)
    return buf.getvalue()


_VISION = re.compile(
    r"/data/(?P<prefix>[\w/]+)/(?P<kind>monthly|daily)/klines/(?P<sym>\w+)/(?P<tf>\w+)/"
    r"\w+-\w+-(?P<period>[\d-]+)\.zip(?P<chk>\.CHECKSUM)?$"
)


class FakeBinance:
    """data.binance.vision ve fapi.binance.com'u taklit eder; tüm istekleri kaydeder."""

    def __init__(self, listing_ms: int = ms(2026, 1, 1)) -> None:
        self.listing_ms = listing_ms
        self.requests: list[httpx.Request] = []
        self.omit_monthly: set[int] = set()  # aylık CSV'den çıkarılacak open_time'lar
        self.omit_rest: set[int] = set()  # REST yanıtından çıkarılacak open_time'lar
        self.bad_checksum = False
        self.daily_micro_header = False  # günlük CSV: mikrosaniye + başlık satırı
        self.vision_status: int | None = None  # tüm vision isteklerine bu kodu döndür
        self.klines_429_first: float | None = None  # ilk klines isteğine 429 + Retry-After
        self._klines_calls = 0
        self._weight = 0
        self.available_monthly: set[str] | None = None  # None = hepsi var
        self.vision_symbols: list[str] = []  # S3 listelemesinde görünecek sembol klasörleri
        self.vision_listing_status: int | None = None

    # --- yardımcılar -----------------------------------------------------
    def count(self, host: str | None = None, contains: str = "") -> int:
        return sum(
            1 for r in self.requests if (host is None or r.url.host == host) and contains in r.url.path
        )

    def bars(self, tf_ms: int, start: int, end_excl: int) -> list[int]:
        first = max(start, self.listing_ms)
        first = ((first + tf_ms - 1) // tf_ms) * tf_ms
        return list(range(first, end_excl, tf_ms))

    # --- ana işleyici ----------------------------------------------------
    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        host, path = request.url.host, request.url.path
        if host == "data.binance.vision":
            return self._vision(request, path)
        if host == "s3-ap-northeast-1.amazonaws.com" and path == "/data.binance.vision":
            return self._vision_listing(request)
        if path.endswith("/exchangeInfo"):
            return httpx.Response(
                200,
                json={
                    "rateLimits": [
                        {"rateLimitType": "REQUEST_WEIGHT", "interval": "MINUTE", "intervalNum": 1, "limit": 2400}
                    ],
                    "symbols": [
                        {"symbol": "BTCUSDT", "quoteAsset": "USDT", "contractType": "PERPETUAL", "status": "TRADING"},
                        {"symbol": "ETHUSDT", "quoteAsset": "USDT", "contractType": "PERPETUAL", "status": "TRADING"},
                        {"symbol": "BTCUSDC", "quoteAsset": "USDC", "contractType": "PERPETUAL", "status": "TRADING"},
                        {"symbol": "ETHUSDT_261225", "quoteAsset": "USDT", "contractType": "CURRENT_QUARTER",
                         "status": "TRADING"},
                    ],
                },
            )
        if path.endswith("/klines"):
            return self._klines(request)
        return httpx.Response(404)

    def _vision_listing(self, request: httpx.Request) -> httpx.Response:
        """S3 ListBucketResult XML'i: prefix altındaki sembol klasörleri."""
        if self.vision_listing_status is not None:
            return httpx.Response(self.vision_listing_status)
        prefix = request.url.params.get("prefix", "")
        marker = request.url.params.get("marker")
        names = sorted(self.vision_symbols)
        if marker:  # basit sayfalama: marker'dan sonraki ilk sembolden devam et
            names = [n for n in names if f"{prefix}{n}/" > marker]
        page, rest = names[:2], names[2:]
        prefixes = "".join(f"<CommonPrefixes><Prefix>{prefix}{n}/</Prefix></CommonPrefixes>" for n in page)
        next_marker = f"{prefix}{page[-1]}/" if rest else ""
        body = (
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            f"<Prefix>{prefix}</Prefix><IsTruncated>{'true' if rest else 'false'}</IsTruncated>"
            f"<NextMarker>{next_marker}</NextMarker>{prefixes}</ListBucketResult>"
        )
        return httpx.Response(200, text=body)

    def _vision(self, request: httpx.Request, path: str) -> httpx.Response:
        if self.vision_status is not None:
            return httpx.Response(self.vision_status, headers={"Retry-After": "3600"})
        m = _VISION.search(path)
        if not m:
            return httpx.Response(404)
        tf_ms = TF_MS[m["tf"]]
        period = m["period"]
        if m["kind"] == "monthly":
            if self.available_monthly is not None and period not in self.available_monthly:
                return httpx.Response(404)
            y, mo = (int(x) for x in period.split("-"))
            start = ms(y, mo, 1)
            end = ms(y + 1, 1, 1) if mo == 12 else ms(y, mo + 1, 1)
            times = [t for t in self.bars(tf_ms, start, end) if t not in self.omit_monthly]
            csv = to_csv([kline_row(t, tf_ms) for t in times])
        else:
            y, mo, d = (int(x) for x in period.split("-"))
            start = ms(y, mo, d)
            times = self.bars(tf_ms, start, start + 86_400_000)
            csv = to_csv(
                [kline_row(t, tf_ms, micro=self.daily_micro_header) for t in times],
                header=self.daily_micro_header,
            )
        if not times:
            return httpx.Response(404)
        blob = make_zip(csv)
        if m["chk"]:
            digest = "0" * 64 if self.bad_checksum else hashlib.sha256(blob).hexdigest()
            return httpx.Response(200, text=f"{digest}  {path.rsplit('/', 1)[-1]}\n")
        return httpx.Response(200, content=blob)

    def _klines(self, request: httpx.Request) -> httpx.Response:
        self._klines_calls += 1
        if self.klines_429_first is not None and self._klines_calls == 1:
            return httpx.Response(429, headers={"Retry-After": str(int(self.klines_429_first))})
        p = request.url.params
        tf_ms = TF_MS[p["interval"]]
        start, end = int(p["startTime"]), int(p["endTime"])
        limit = min(int(p.get("limit", 500)), 1000)
        times = [t for t in self.bars(tf_ms, start, end + 1) if t not in self.omit_rest][:limit]
        self._weight += 5
        return httpx.Response(
            200,
            json=[kline_row(t, tf_ms) for t in times],
            headers={"X-MBX-USED-WEIGHT-1M": str(self._weight)},
        )


@pytest.fixture
def fake() -> FakeBinance:
    return FakeBinance()
