"""Optional local on-disk Parquet cache for macOS client."""

from __future__ import annotations

import hashlib
import os
from pathlib import Path
from typing import Optional

import pandas as pd


class LocalDiskCache:
    """Stores downloaded DataFrames as Parquet files keyed by request parameters."""

    def __init__(self, cache_dir: Optional[str] = None) -> None:
        if cache_dir is None:
            self.enabled = False
            self.root = Path(".")
        else:
            self.enabled = True
            self.root = Path(cache_dir).expanduser()
            self.root.mkdir(parents=True, exist_ok=True)

    def _key_path(self, key: str) -> Path:
        digest = hashlib.sha256(key.encode("utf-8")).hexdigest()[:32]
        return self.root / f"{digest}.parquet"

    def get(self, key: str) -> Optional[pd.DataFrame]:
        if not self.enabled:
            return None
        path = self._key_path(key)
        if not path.exists():
            return None
        try:
            return pd.read_parquet(path)
        except Exception:
            return None

    def put(self, key: str, df: pd.DataFrame) -> None:
        if not self.enabled or df.empty:
            return
        path = self._key_path(key)
        tmp = path.with_suffix(".parquet.tmp")
        df.to_parquet(tmp, index=True, compression="snappy")
        os.replace(tmp, path)
