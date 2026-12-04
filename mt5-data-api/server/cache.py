"""Local Parquet cache per symbol+timeframe and thread-safe in-memory LRU cache."""

from __future__ import annotations

import hashlib
import os
import threading
from collections import OrderedDict
from pathlib import Path
from typing import Any, Optional

import pandas as pd

from server.models import TimeframeEnum


class ParquetRatesCache:
    """Thread-safe on-disk Parquet cache partitioned by (symbol, timeframe)."""

    COLUMNS = [
        "time_unix",
        "open",
        "high",
        "low",
        "close",
        "tick_volume",
        "spread",
        "real_volume",
    ]

    def __init__(self, data_dir: str) -> None:
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self._locks: dict[str, threading.Lock] = {}
        self._locks_guard = threading.Lock()

    def _get_lock(self, key: str) -> threading.Lock:
        with self._locks_guard:
            if key not in self._locks:
                self._locks[key] = threading.Lock()
            return self._locks[key]

    def _path(self, symbol: str, timeframe: TimeframeEnum) -> Path:
        safe_sym = symbol.replace("/", "_").replace("\\", "_")
        return self.data_dir / f"{safe_sym}_{timeframe.value}.parquet"

    def read_all(self, symbol: str, timeframe: TimeframeEnum) -> pd.DataFrame:
        key = f"{symbol}_{timeframe.value}"
        path = self._path(symbol, timeframe)
        with self._get_lock(key):
            if not path.exists():
                return pd.DataFrame(columns=self.COLUMNS)
            return pd.read_parquet(path)

    def get_bounds(self, symbol: str, timeframe: TimeframeEnum) -> tuple[Optional[int], Optional[int], int]:
        """Return (min_time_unix, max_time_unix, row_count) for cached data."""
        df = self.read_all(symbol, timeframe)
        if df.empty:
            return None, None, 0
        return int(df["time_unix"].iloc[0]), int(df["time_unix"].iloc[-1]), len(df)

    def get_range(
        self, symbol: str, timeframe: TimeframeEnum, start_unix: int, end_unix: int
    ) -> pd.DataFrame:
        df = self.read_all(symbol, timeframe)
        if df.empty:
            return df
        mask = (df["time_unix"] >= start_unix) & (df["time_unix"] <= end_unix)
        return df.loc[mask].reset_index(drop=True)

    def get_latest(self, symbol: str, timeframe: TimeframeEnum, count: int) -> pd.DataFrame:
        df = self.read_all(symbol, timeframe)
        if df.empty:
            return df
        return df.iloc[-count:].reset_index(drop=True)

    def upsert(self, symbol: str, timeframe: TimeframeEnum, new_df: pd.DataFrame) -> int:
        """Merge new_df into the symbol+timeframe Parquet file atomically."""
        if new_df.empty:
            return 0
        key = f"{symbol}_{timeframe.value}"
        path = self._path(symbol, timeframe)
        incoming = new_df[self.COLUMNS].copy()

        with self._get_lock(key):
            if path.exists():
                existing = pd.read_parquet(path)
                combined = pd.concat([existing, incoming], ignore_index=True)
            else:
                combined = incoming

            combined = (
                combined.sort_values("time_unix", ascending=True)
                .drop_duplicates(subset=["time_unix"], keep="last")
                .reset_index(drop=True)
            )
            tmp_path = path.with_suffix(".parquet.tmp")
            combined.to_parquet(tmp_path, index=False, compression="snappy")
            os.replace(tmp_path, path)
            return len(combined)


class HotQueryLRU:
    """Thread-safe in-memory LRU cache with ETag support for hot API responses."""

    def __init__(self, max_entries: int = 256) -> None:
        self.max_entries = max(1, max_entries)
        self._store: OrderedDict[str, tuple[str, Any]] = OrderedDict()
        self._lock = threading.Lock()

    @staticmethod
    def compute_etag(payload_bytes: bytes) -> str:
        return f'"{hashlib.sha256(payload_bytes).hexdigest()[:24]}"'

    def get(self, key: str) -> Optional[tuple[str, Any]]:
        with self._lock:
            item = self._store.get(key)
            if item is None:
                return None
            self._store.move_to_end(key)
            return item

    def put(self, key: str, etag: str, value: Any) -> None:
        with self._lock:
            if key in self._store:
                self._store.move_to_end(key)
            self._store[key] = (etag, value)
            while len(self._store) > self.max_entries:
                self._store.popitem(last=False)

    def invalidate_prefix(self, prefix: str) -> None:
        with self._lock:
            keys = [k for k in self._store if k.startswith(prefix)]
            for k in keys:
                del self._store[k]

    def clear(self) -> None:
        with self._lock:
            self._store.clear()
