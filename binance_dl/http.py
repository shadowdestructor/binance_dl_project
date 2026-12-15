"""HTTP katmanı: hız sınırlayıcıya bağlı, yeniden deneme politikası olan istemci."""

from __future__ import annotations

import logging
import random
import time
from typing import Any, Callable

import httpx

from .ratelimiter import BlockedError, IPBannedError, RequestGate

log = logging.getLogger("binance_dl.http")

DEFAULT_BAN_SECONDS = 120  # Binance'in belgelediği en kısa ban süresi


class DownloadError(RuntimeError):
    pass


def _retry_after(resp: httpx.Response) -> float | None:
    raw = resp.headers.get("Retry-After")
    if raw is None:
        return None
    try:
        return max(0.0, float(raw))
    except ValueError:
        return None


def _used_weight_1m(resp: httpx.Response) -> int | None:
    for key, value in resp.headers.items():
        k = key.lower()
        if k.startswith("x-mbx-used-weight") and k.endswith("1m"):
            try:
                return int(value)
            except ValueError:
                return None
    return None


class Fetcher:
    """GET istekleri: 429 -> Retry-After kadar bekle, 418 -> dur, 5xx/timeout -> geri çekilme."""

    def __init__(
        self,
        client: httpx.Client,
        gate: RequestGate,
        *,
        max_retries: int = 5,
        polite: tuple[float, float] = (0.05, 0.25),
        sleep: Callable[[float], None] = time.sleep,
        rng: random.Random | None = None,
    ) -> None:
        self.client = client
        self.gate = gate
        self.max_retries = max_retries
        self.polite = polite
        self._sleep = sleep
        self._rng = rng or random.Random()

    def _backoff(self, attempt: int) -> float:
        return min(60.0, 2.0**attempt) * (0.5 + self._rng.random())

    def get(
        self,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        weight: int = 0,
        allow_404: bool = True,
    ) -> httpx.Response | None:
        """200 ise Response, 404 ve allow_404 ise None döner. Diğer durumlarda istisna fırlatır."""
        attempt = 0
        forbidden_seen = False
        while True:
            if weight:
                self.gate.acquire(weight)
            else:
                self.gate.wait_ready()
            lo, hi = self.polite
            if hi > 0:
                self._sleep(self._rng.uniform(lo, hi))

            try:
                resp = self.client.get(url, params=params)
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                attempt += 1
                if attempt > self.max_retries:
                    raise DownloadError(f"Ağ hatası, deneme hakkı bitti: {url}: {exc!r}") from exc
                delay = self._backoff(attempt)
                log.warning("Ağ hatası (%s), %.1f sn sonra tekrar: %s", type(exc).__name__, delay, url)
                self._sleep(delay)
                continue

            used = _used_weight_1m(resp)
            if used is not None:
                self.gate.report_server_weight(used)

            status = resp.status_code
            if status == 200:
                return resp
            if status == 404 and allow_404:
                return None

            if status == 418:
                seconds = _retry_after(resp) or DEFAULT_BAN_SECONDS
                until = self.gate.ban(seconds)
                log.error("HTTP 418: IP banlandı. Retry-After=%s sn. Tüm istekler durduruluyor.", seconds)
                raise IPBannedError(until)

            if status == 429:
                wait = _retry_after(resp)
                if wait is None:
                    wait = self.gate.seconds_to_next_minute()
                self.gate.hold(wait)
                attempt += 1
                log.warning("HTTP 429: %.1f sn bekleniyor (deneme %d)", wait, attempt)
                if attempt > self.max_retries:
                    raise DownloadError(f"Sürekli 429 alındı: {url}")
                continue

            if status == 403:
                if forbidden_seen:
                    raise BlockedError(f"HTTP 403 (tekrarlandı), erişim engelli: {url}")
                forbidden_seen = True
                self.gate.hold(60)
                log.warning("HTTP 403: 60 sn bekleyip bir kez daha denenecek: %s", url)
                continue

            if status == 451:
                raise BlockedError("HTTP 451: Bu konumdan erişim kısıtlı (bölge engeli).")

            if status >= 500:
                attempt += 1
                if attempt > self.max_retries:
                    raise DownloadError(f"HTTP {status}, deneme hakkı bitti: {url}")
                delay = self._backoff(attempt)
                log.warning("HTTP %d, %.1f sn sonra tekrar: %s", status, delay, url)
                self._sleep(delay)
                continue

            raise DownloadError(f"Beklenmeyen HTTP {status}: {url}")
