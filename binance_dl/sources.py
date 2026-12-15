"""Veri kaynakları: data.binance.vision (zip + sha256) ve REST /klines."""

from __future__ import annotations

import hashlib
import io
import logging
import zipfile
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from typing import Iterable

import polars as pl

from .config import (
    EXCHANGE_INFO_WEIGHT_ESTIMATE,
    REST_KLINES_WEIGHT_ESTIMATE,
    TF_MS,
    VISION_BASE,
    VISION_S3_BASE,
    Market,
)
from .http import DownloadError, Fetcher
from .parser import empty_frame, parse_rest_rows

log = logging.getLogger("binance_dl.sources")


class ChecksumError(DownloadError):
    pass


@dataclass(frozen=True)
class SymbolInfo:
    """exchangeInfo'daki bir sembolün filtrelemede kullanılan alanları."""

    symbol: str
    quote_asset: str = ""
    contract_type: str = ""
    status: str = ""


def vision_url(market: Market, symbol: str, tf: str, period: str, *, daily: bool) -> str:
    """period: aylık için 'YYYY-MM', günlük için 'YYYY-MM-DD'."""
    kind = "daily" if daily else "monthly"
    return f"{VISION_BASE}/data/{market.vision_prefix}/{kind}/klines/{symbol}/{tf}/{symbol}-{tf}-{period}.zip"


def _csv_from_zip(blob: bytes) -> bytes:
    with zipfile.ZipFile(io.BytesIO(blob)) as zf:
        names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        if not names:
            raise DownloadError("Zip içinde CSV bulunamadı")
        return zf.read(names[0])


def fetch_vision_csv(fetcher: Fetcher, url: str, *, checksum_attempts: int = 3) -> bytes | None:
    """Zip'i indirir, .CHECKSUM (sha256) ile doğrular, CSV baytlarını döndürür. Dosya yoksa None."""
    for attempt in range(1, checksum_attempts + 1):
        resp = fetcher.get(url)
        if resp is None:
            return None
        blob = resp.content
        chk = fetcher.get(url + ".CHECKSUM")
        if chk is None:
            log.warning("CHECKSUM dosyası yok, doğrulama atlandı: %s", url)
            return _csv_from_zip(blob)
        tokens = chk.text.split()
        expected = tokens[0].lower() if tokens else ""
        actual = hashlib.sha256(blob).hexdigest()
        if expected == actual:
            return _csv_from_zip(blob)
        log.warning("Checksum uyuşmuyor (deneme %d/%d): %s", attempt, checksum_attempts, url)
    raise ChecksumError(f"Checksum doğrulanamadı: {url}")


def fetch_exchange_info(fetcher: Fetcher, market: Market) -> tuple[int | None, list[SymbolInfo]]:
    """exchangeInfo'dan dakikalık REQUEST_WEIGHT limitini ve sembol bilgilerini okur."""
    resp = fetcher.get(
        market.rest_base + market.info_path,
        weight=EXCHANGE_INFO_WEIGHT_ESTIMATE,
        allow_404=False,
    )
    assert resp is not None
    data = resp.json()
    limit: int | None = None
    for item in data.get("rateLimits", []):
        if (
            item.get("rateLimitType") == "REQUEST_WEIGHT"
            and str(item.get("interval", "")).upper() == "MINUTE"
            and int(item.get("intervalNum", 0)) == 1
        ):
            limit = int(item["limit"])
            break
    symbols = [
        SymbolInfo(
            symbol=str(item["symbol"]),
            quote_asset=str(item.get("quoteAsset", "")).upper(),
            contract_type=str(item.get("contractType", "")).upper(),
            status=str(item.get("status", "")).upper(),
        )
        for item in data.get("symbols", [])
        if isinstance(item, dict) and item.get("symbol")
    ]
    return limit, symbols


def select_symbols(
    infos: Iterable[SymbolInfo],
    quotes: Iterable[str],
    *,
    include_non_trading: bool = False,
) -> list[str]:
    """exchangeInfo sembollerini quote asset (+ futures'ta PERPETUAL) ile filtreler.

    `include_non_trading` delist/askıdaki sembolleri de kapsar; bunlar yalnızca
    `--include-delisted` ile istenir. Spot tarafında contractType boştur ve filtre uygulanmaz.
    """
    wanted = {q.upper() for q in quotes}
    selected: set[str] = set()
    for info in infos:
        symbol = info.symbol.upper()
        quote_ok = info.quote_asset in wanted if info.quote_asset else symbol.endswith(tuple(wanted))
        if not quote_ok:
            continue
        if info.contract_type and info.contract_type != "PERPETUAL":
            continue
        if not include_non_trading and info.status and info.status != "TRADING":
            continue
        selected.add(symbol)
    return sorted(selected)


def filter_vision_symbol_names(names: Iterable[str], quotes: Iterable[str]) -> list[str]:
    """Vision klasör adlarını quote asset'e göre filtreler; teslimat sözleşmelerini (_ içeren) atlar."""
    suffixes = tuple(q.upper() for q in quotes)
    return sorted({n.upper() for n in names if "_" not in n and n.upper().endswith(suffixes)})


def _xml_local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def parse_vision_listing(xml_text: str) -> tuple[list[str], str | None, bool]:
    """S3 ListBucketResult XML'ini (sembol adları, sonraki marker, kesildi mi) olarak ayrıştırır."""
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError as exc:
        raise DownloadError(f"Vision sembol listesi ayrıştırılamadı: {exc}") from exc

    symbols: list[str] = []
    last_prefix: str | None = None
    fields: dict[str, str] = {}
    for el in root.iter():
        tag = _xml_local(el.tag)
        if tag == "CommonPrefixes":
            # Yalnızca alt klasörler; isteğin kendi <Prefix>'i sembol değildir.
            for child in el:
                if _xml_local(child.tag) != "Prefix" or not child.text:
                    continue
                last_prefix = child.text
                name = child.text.rstrip("/").rsplit("/", 1)[-1]
                if name:
                    symbols.append(name)
        elif tag in ("IsTruncated", "NextMarker") and el.text is not None:
            fields[tag] = el.text

    truncated = fields.get("IsTruncated", "false").strip().lower() == "true"
    marker = (fields.get("NextMarker") or last_prefix) if truncated else None
    return symbols, marker, truncated


def fetch_vision_symbols(fetcher: Fetcher, market: Market, *, max_pages: int = 20) -> list[str]:
    """data.binance.vision'da aylık klines klasörü bulunan tüm sembol adlarını listeler.

    exchangeInfo delist olmuş sembolleri içermediği için `--include-delisted` bunu kullanır.
    S3 listelemesi 1000 klasörde kesildiğinden marker ile sayfalanır.
    """
    prefix = f"data/{market.vision_prefix}/monthly/klines/"
    names: set[str] = set()
    marker: str | None = None
    for _ in range(max_pages):
        params = {"delimiter": "/", "prefix": prefix}
        if marker:
            params["marker"] = marker
        resp = fetcher.get(VISION_S3_BASE, params=params, allow_404=False)
        assert resp is not None
        page, marker, truncated = parse_vision_listing(resp.text)
        names.update(page)
        if not truncated or not marker:
            return sorted(names)
    log.warning("Vision sembol listesi %d sayfada kesildi; liste eksik olabilir", max_pages)
    return sorted(names)


def fetch_rest_klines(
    fetcher: Fetcher,
    market: Market,
    symbol: str,
    tf: str,
    start_ms: int,
    end_ms: int,
    *,
    max_pages: int = 1000,
) -> tuple[pl.DataFrame, int, bool]:
    """[start_ms, end_ms] aralığını REST ile sayfalayarak çeker.

    Döndürür: (veri, yapılan istek sayısı, kesildi_mi). Binance'te her sayfa en fazla 1000 mumdur.
    """
    tf_ms = TF_MS[tf]
    url = market.rest_base + market.klines_path
    frames: list[pl.DataFrame] = []
    cur = start_ms
    pages = 0
    truncated = False
    while cur <= end_ms:
        if pages >= max_pages:
            truncated = True
            break
        resp = fetcher.get(
            url,
            params={"symbol": symbol, "interval": tf, "startTime": cur, "endTime": end_ms, "limit": 1000},
            weight=REST_KLINES_WEIGHT_ESTIMATE,
            allow_404=False,
        )
        assert resp is not None
        pages += 1
        rows = resp.json()
        if not rows:
            break
        frames.append(parse_rest_rows(rows, symbol))
        last_open = int(rows[-1][0])
        if len(rows) < 1000:
            break
        cur = last_open + tf_ms
    if not frames:
        return empty_frame(), pages, truncated
    return pl.concat(frames), pages, truncated
