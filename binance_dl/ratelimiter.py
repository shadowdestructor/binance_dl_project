"""IP bazlı ortak hız sınırlayıcı.

Binance limitleri API anahtarına değil IP'ye bağlıdır. Bu yüzden tüm iş parçacıkları
TEK bir RequestGate örneğini paylaşmalıdır.
"""

from __future__ import annotations

import threading
import time
from typing import Callable


class IPBannedError(RuntimeError):
    """HTTP 418: IP banlandı. Ban bitmeden istek göndermek banı uzatır."""

    def __init__(self, until_epoch: float):
        self.until_epoch = until_epoch
        super().__init__(f"IP banlandı, ban bitişi (epoch): {until_epoch:.0f}")


class BlockedError(RuntimeError):
    """403/451 gibi, yeniden denemenin anlamsız olduğu engelleme."""


class RequestGate:
    """Dakikalık ağırlık bütçesi + 429 bekleme + 418 ban takibi (iş parçacığı güvenli)."""

    def __init__(
        self,
        weight_limit: int,
        ratio: float = 0.5,
        *,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._clock = clock
        self._sleep = sleep
        self._lock = threading.Lock()
        self._budget = 1
        self._ratio = ratio
        self._used = 0
        self._server_used = 0
        self._window: int | None = None
        self._hold_until = 0.0
        self._banned_until = 0.0
        self.set_limit(weight_limit)

    # --- yapılandırma -------------------------------------------------
    def set_limit(self, weight_limit: int) -> None:
        with self._lock:
            self._budget = max(1, int(weight_limit * self._ratio))

    @property
    def budget(self) -> int:
        return self._budget

    @property
    def banned_until(self) -> float:
        return self._banned_until

    # --- durum güncellemeleri ----------------------------------------
    def _roll_window(self, now: float) -> int:
        win = int(now // 60)
        if win != self._window:
            self._window = win
            self._used = 0
            self._server_used = 0
        return win

    def report_server_weight(self, used: int) -> None:
        """Yanıt başlığındaki (X-MBX-USED-WEIGHT-1M) değeri bildir; yerel sayaçtan önceliklidir."""
        with self._lock:
            self._roll_window(self._clock())
            self._server_used = max(self._server_used, used)

    def hold(self, seconds: float) -> None:
        """429 sonrası: tüm iş parçacıkları bu süre boyunca bekler."""
        with self._lock:
            self._hold_until = max(self._hold_until, self._clock() + max(0.0, seconds))

    def ban(self, seconds: float) -> float:
        """418 sonrası: tüm istekleri durdur. Bitiş zamanını (epoch) döndürür."""
        with self._lock:
            self._banned_until = max(self._banned_until, self._clock() + max(0.0, seconds))
            return self._banned_until

    def seconds_to_next_minute(self) -> float:
        now = self._clock()
        return (int(now // 60) + 1) * 60 - now + 0.5

    # --- bekleme ------------------------------------------------------
    def wait_ready(self) -> None:
        """Ban/hold durumunu bekler; ağırlık harcamaz (statik dosya indirmeleri için)."""
        while True:
            with self._lock:
                now = self._clock()
                if self._banned_until > now:
                    raise IPBannedError(self._banned_until)
                wait = self._hold_until - now
            if wait <= 0:
                return
            self._sleep(wait)

    def acquire(self, weight: int) -> None:
        """`weight` kadar bütçe ayrılana kadar bekler."""
        if weight > self._budget:
            raise ValueError(f"İstek ağırlığı ({weight}) bütçeyi ({self._budget}) aşıyor")
        while True:
            wait = 0.0
            with self._lock:
                now = self._clock()
                if self._banned_until > now:
                    raise IPBannedError(self._banned_until)
                if self._hold_until > now:
                    wait = self._hold_until - now
                else:
                    self._roll_window(now)
                    current = max(self._used, self._server_used)
                    if current + weight <= self._budget:
                        self._used = current + weight
                        return
                    wait = (int(now // 60) + 1) * 60 - now + 0.5
            self._sleep(wait)
