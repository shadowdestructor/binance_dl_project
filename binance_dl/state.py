"""Çalıştırmalar arası küçük durum dosyası (JSON): tamamlanan aylar, doldurulamayan boşluklar, ban."""

from __future__ import annotations

import json
import os
import threading
import time
from pathlib import Path


class State:
    def __init__(self, out: Path) -> None:
        self.path = out / ".state" / "state.json"
        self._lock = threading.Lock()
        self._data: dict = {"months": {}, "unfillable": {}, "ban_until": 0.0}
        self._load()

    def _load(self) -> None:
        try:
            loaded = json.loads(self.path.read_text(encoding="utf-8"))
        except (FileNotFoundError, json.JSONDecodeError):
            return
        for key in self._data:
            if key in loaded:
                self._data[key] = loaded[key]

    def _save_locked(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(self._data, indent=1, sort_keys=True), encoding="utf-8")
        os.replace(tmp, self.path)

    # --- aylar ---------------------------------------------------------
    @staticmethod
    def month_key(symbol: str, tf: str, year: int, month: int) -> str:
        return f"{symbol}|{tf}|{year:04d}-{month:02d}"

    def month_status(self, key: str) -> str | None:
        with self._lock:
            return self._data["months"].get(key)

    def set_month(self, key: str, status: str) -> None:
        with self._lock:
            self._data["months"][key] = status
            self._save_locked()

    # --- doldurulamayan boşluklar --------------------------------------
    def unfillable(self, symbol: str, tf: str) -> list[tuple[int, int]]:
        with self._lock:
            return [tuple(x) for x in self._data["unfillable"].get(f"{symbol}|{tf}", [])]

    def add_unfillable(self, symbol: str, tf: str, start_ms: int, end_ms: int) -> None:
        with self._lock:
            lst = self._data["unfillable"].setdefault(f"{symbol}|{tf}", [])
            if [start_ms, end_ms] not in lst:
                lst.append([start_ms, end_ms])
            self._save_locked()

    # --- ban -----------------------------------------------------------
    def ban_until(self) -> float:
        with self._lock:
            return float(self._data.get("ban_until", 0.0))

    def set_ban(self, until_epoch: float) -> None:
        with self._lock:
            self._data["ban_until"] = until_epoch
            self._save_locked()

    def remaining_ban_seconds(self) -> float:
        return max(0.0, self.ban_until() - time.time())
