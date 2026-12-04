"""Thin, high-performance Python client for the MT5 Historical Data API."""

from __future__ import annotations

import io
import sys
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Optional, Sequence, Union

import httpx
import pandas as pd

from mt5data_client.cache import LocalDiskCache
from mt5data_client.exceptions import (
    AuthError,
    MT5DataError,
    RateLimitError,
    ServerUnavailable,
    SymbolNotFound,
)


def _parse_dt(val: Union[str, datetime]) -> datetime:
    if isinstance(val, datetime):
        return val.astimezone(timezone.utc) if val.tzinfo else val.replace(tzinfo=timezone.utc)
    s = val.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    dt = datetime.fromisoformat(s)
    return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _print_progress(prefix: str, done: int, total: int) -> None:
    if total <= 1:
        return
    pct = min(100, int((done / total) * 100))
    bar_len = 24
    filled = int(bar_len * done / total)
    bar = "#" * filled + "-" * (bar_len - filled)
    sys.stderr.write(f"\r{prefix} [{bar}] {done}/{total} ({pct}%)")
    if done >= total:
        sys.stderr.write("\n")
    sys.stderr.flush()


class MT5Data:
    """Client for the remote MT5 Historical Data API.

    Never imports MetaTrader5; works on macOS (Apple Silicon & Intel), Linux, and Windows.
    """

    def __init__(
        self,
        base_url: str,
        api_key: str,
        timeout: float = 30.0,
        max_retries: int = 3,
        cache_dir: Optional[str] = None,
        prefer_parquet: bool = True,
        show_progress: bool = True,
        verify_ssl: bool = True,
        transport: Optional[httpx.BaseTransport] = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.max_retries = max_retries
        self.prefer_parquet = prefer_parquet
        self.show_progress = show_progress
        self.cache = LocalDiskCache(cache_dir)

        headers = {
            "X-API-Key": api_key,
            "Accept-Encoding": "gzip",
        }
        self._client = httpx.Client(
            base_url=self.base_url,
            headers=headers,
            timeout=timeout,
            verify=verify_ssl,
            transport=transport,
        )

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> "MT5Data":
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()

    def _request(
        self,
        method: str,
        path: str,
        params: Optional[dict[str, Any]] = None,
        json_body: Optional[dict[str, Any]] = None,
    ) -> httpx.Response:
        delay = 0.5
        last_exc: Optional[Exception] = None
        for attempt in range(self.max_retries + 1):
            try:
                resp = self._client.request(method, path, params=params, json=json_body)
            except httpx.TransportError as exc:
                last_exc = exc
                if attempt < self.max_retries:
                    time.sleep(delay)
                    delay *= 2
                    continue
                raise ServerUnavailable(f"Network error contacting {self.base_url}: {exc}") from exc

            if resp.status_code in (401, 403):
                raise AuthError(resp.text)
            if resp.status_code == 404:
                raise SymbolNotFound(resp.text)
            if resp.status_code == 429:
                retry_after = resp.headers.get("Retry-After")
                ra_int = int(retry_after) if retry_after and retry_after.isdigit() else None
                raise RateLimitError(resp.text, retry_after=ra_int)
            if resp.status_code >= 500:
                if attempt < self.max_retries:
                    time.sleep(delay)
                    delay *= 2
                    continue
                raise ServerUnavailable(f"Server error {resp.status_code}: {resp.text}")
            if resp.status_code >= 400:
                raise MT5DataError(f"HTTP {resp.status_code}: {resp.text}")
            return resp

        raise ServerUnavailable(f"Request failed: {last_exc}")

    @staticmethod
    def _to_utc_index(df: pd.DataFrame) -> pd.DataFrame:
        if df.empty:
            return df
        work = df.copy()
        if "time_unix" in work.columns:
            idx = pd.to_datetime(work["time_unix"], unit="s", utc=True)
        elif "time" in work.columns:
            idx = pd.to_datetime(work["time"], utc=True)
        else:
            return work
        work.index = idx
        work.index.name = "time"
        return work

    def health(self) -> dict[str, Any]:
        return self._request("GET", "/health").json()

    def symbols(
        self, group: Optional[str] = None, only_visible: bool = False
    ) -> list[dict[str, Any]]:
        params: dict[str, Any] = {"only_visible": str(only_visible).lower()}
        if group:
            params["group"] = group
        return self._request("GET", "/symbols", params=params).json()

    def symbol(self, symbol: str) -> dict[str, Any]:
        return self._request("GET", f"/symbol/{symbol}").json()

    def _fetch_rates_single(
        self,
        symbol: str,
        timeframe: str,
        start: Optional[str],
        end: Optional[str],
        count: Optional[int],
        tz: str,
    ) -> pd.DataFrame:
        params: dict[str, Any] = {
            "symbol": symbol,
            "timeframe": timeframe,
            "tz": tz,
        }
        if start is not None:
            params["start"] = start
        if end is not None:
            params["end"] = end
        if count is not None:
            params["count"] = count

        if self.prefer_parquet:
            try:
                p_params = {**params, "format": "parquet"}
                resp = self._request("GET", "/rates", params=p_params)
                df = pd.read_parquet(io.BytesIO(resp.content))
                return self._to_utc_index(df)
            except Exception as exc:
                # Re-raise auth/rate/not-found/server errors; only fallback on decode issues
                if isinstance(exc, (AuthError, RateLimitError, SymbolNotFound, ServerUnavailable, MT5DataError)):
                    raise

        j_params = {**params, "format": "json"}
        payload = self._request("GET", "/rates", params=j_params).json()
        df = pd.DataFrame(payload.get("data", []))
        return self._to_utc_index(df)

    def rates(
        self,
        symbol: str,
        timeframe: str = "H1",
        start: Optional[Union[str, datetime]] = None,
        end: Optional[Union[str, datetime]] = None,
        count: Optional[int] = None,
        tz: str = "UTC",
        chunk_days: int = 365,
        use_cache: bool = True,
    ) -> pd.DataFrame:
        """Fetch historical OHLCV bars as a pandas DataFrame with UTC DatetimeIndex."""
        cache_key = f"rates:{symbol}:{timeframe}:{start}:{end}:{count}:{tz}"
        if use_cache and count is None:
            cached = self.cache.get(cache_key)
            if cached is not None:
                return cached

        if count is not None or start is None:
            df = self._fetch_rates_single(
                symbol,
                timeframe,
                _parse_dt(start).isoformat() if start else None,
                _parse_dt(end).isoformat() if end else None,
                count,
                tz,
            )
            return df

        start_dt = _parse_dt(start)
        end_dt = _parse_dt(end) if end else datetime.now(timezone.utc)
        total_days = (end_dt - start_dt).total_seconds() / 86400.0

        if total_days <= chunk_days:
            df = self._fetch_rates_single(
                symbol, timeframe, start_dt.isoformat(), end_dt.isoformat(), None, tz
            )
        else:
            # Automatic chunking for long date ranges
            chunks: list[tuple[datetime, datetime]] = []
            cur = start_dt
            step = timedelta(days=chunk_days)
            while cur < end_dt:
                nxt = min(cur + step, end_dt)
                chunks.append((cur, nxt))
                cur = nxt

            frames: list[pd.DataFrame] = []
            for idx, (c_start, c_end) in enumerate(chunks, start=1):
                part = self._fetch_rates_single(
                    symbol, timeframe, c_start.isoformat(), c_end.isoformat(), None, tz
                )
                if not part.empty:
                    frames.append(part)
                if self.show_progress:
                    _print_progress(f"{symbol} {timeframe}", idx, len(chunks))

            if frames:
                df = pd.concat(frames)
                df = df[~df.index.duplicated(keep="last")].sort_index()
            else:
                df = pd.DataFrame()

        if use_cache and not df.empty:
            self.cache.put(cache_key, df)
        return df

    def latest(
        self, symbol: str, timeframe: str = "M1", count: int = 100, tz: str = "UTC"
    ) -> pd.DataFrame:
        params = {
            "symbol": symbol,
            "timeframe": timeframe,
            "count": count,
            "tz": tz,
            "format": "parquet" if self.prefer_parquet else "json",
        }
        resp = self._request("GET", "/latest", params=params)
        if self.prefer_parquet:
            df = pd.read_parquet(io.BytesIO(resp.content))
        else:
            df = pd.DataFrame(resp.json().get("data", []))
        return self._to_utc_index(df)

    def multi(
        self,
        symbols: Sequence[str],
        timeframe: str = "D1",
        start: Union[str, datetime] = "2020-01-01",
        end: Optional[Union[str, datetime]] = None,
        tz: str = "UTC",
    ) -> pd.DataFrame:
        """Fetch aligned close-price matrix (wide DataFrame) for multiple symbols."""
        start_iso = _parse_dt(start).isoformat()
        end_iso = _parse_dt(end).isoformat() if end else datetime.now(timezone.utc).isoformat()
        params = {
            "symbols": ",".join(symbols),
            "timeframe": timeframe,
            "start": start_iso,
            "end": end_iso,
            "tz": tz,
            "format": "parquet" if self.prefer_parquet else "json",
        }
        resp = self._request("GET", "/rates/multi", params=params)
        if self.prefer_parquet:
            df = pd.read_parquet(io.BytesIO(resp.content))
        else:
            df = pd.DataFrame(resp.json().get("data", []))
        return self._to_utc_index(df)

    def ticks(
        self,
        symbol: str,
        start: Union[str, datetime],
        end: Optional[Union[str, datetime]] = None,
        flags: str = "ALL",
        limit_per_page: int = 20000,
        tz: str = "UTC",
    ) -> pd.DataFrame:
        """Fetch tick data with automatic cursor pagination."""
        start_iso = _parse_dt(start).isoformat()
        end_iso = _parse_dt(end).isoformat() if end else datetime.now(timezone.utc).isoformat()
        cursor: Optional[str] = None
        frames: list[pd.DataFrame] = []

        while True:
            params: dict[str, Any] = {
                "symbol": symbol,
                "start": start_iso,
                "end": end_iso,
                "flags": flags,
                "limit": limit_per_page,
                "tz": tz,
                "format": "json",
            }
            if cursor is not None:
                params["cursor"] = cursor
            payload = self._request("GET", "/ticks", params=params).json()
            rows = payload.get("data", [])
            if rows:
                frames.append(pd.DataFrame(rows))
            if not payload.get("has_more") or not payload.get("next_cursor"):
                break
            cursor = payload["next_cursor"]

        if not frames:
            return pd.DataFrame()
        df = pd.concat(frames, ignore_index=True)
        if "time_msc" in df.columns:
            df.index = pd.to_datetime(df["time_msc"], unit="ms", utc=True)
            df.index.name = "time"
        return df

    def batch(self, items: list[dict[str, Any]], tz: str = "UTC") -> dict[str, pd.DataFrame]:
        """Fetch multiple (symbol, timeframe) datasets in one HTTP request."""
        payload = self._request("POST", "/rates/batch", json_body={"items": items, "tz": tz}).json()
        out: dict[str, pd.DataFrame] = {}
        for res in payload.get("results", []):
            key = f"{res['symbol']}_{res['timeframe']}"
            out[key] = self._to_utc_index(pd.DataFrame(res.get("data", [])))
        return out
