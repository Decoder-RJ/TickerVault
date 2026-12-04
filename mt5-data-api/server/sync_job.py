"""Background incremental sync job, startup backfill (chunked), watchdog, and alerting."""

from __future__ import annotations

import logging
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Optional

import httpx

from server.cache import HotQueryLRU, ParquetRatesCache
from server.config import AppConfig
from server.models import TIMEFRAME_SECONDS, TimeframeEnum
from server.mt5_worker import MT5Worker
from server.timeutil import parse_datetime_param

logger = logging.getLogger("mt5data.sync")


class SyncManager:
    """Manages startup backfill, periodic incremental bar sync, watchdog, and alerts."""

    def __init__(
        self,
        config: AppConfig,
        worker: MT5Worker,
        parquet_cache: ParquetRatesCache,
        lru_cache: HotQueryLRU,
    ) -> None:
        self.config = config
        self.worker = worker
        self.parquet_cache = parquet_cache
        self.lru_cache = lru_cache
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._last_alert_ts = 0.0
        self.last_sync_utc: Optional[int] = None

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._run, name="sync-manager", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=5.0)
            self._thread = None

    def _send_alert(self, message: str) -> None:
        url = self.config.alerting.webhook_url
        if not url:
            return
        now = time.monotonic()
        if now - self._last_alert_ts < self.config.alerting.cooldown_sec:
            return
        self._last_alert_ts = now
        try:
            with httpx.Client(timeout=5.0) as client:
                client.post(url, json={"text": f"[TickVault] {message}"})
        except Exception as exc:
            logger.warning("Failed to send alert webhook: %s", exc)

    def _chunked_fetch_and_cache(
        self,
        symbol: str,
        timeframe: TimeframeEnum,
        start_utc: datetime,
        end_utc: datetime,
    ) -> int:
        """Fetch bars in date-range chunks to respect MT5 max_bars_per_call."""
        tf_sec = TIMEFRAME_SECONDS[timeframe]
        max_bars = max(500, self.config.mt5.max_bars_per_call)
        chunk_span = timedelta(seconds=tf_sec * max_bars)
        cur = start_utc
        total_upserted = 0
        while cur < end_utc and not self._stop_event.is_set():
            nxt = min(cur + chunk_span, end_utc)
            try:
                df = self.worker.copy_rates_range(symbol, timeframe, cur, nxt)
                if not df.empty:
                    total_upserted = self.parquet_cache.upsert(symbol, timeframe, df)
                    self.lru_cache.invalidate_prefix(f"rates:{symbol}:{timeframe.value}")
            except Exception as exc:
                logger.warning("Chunk fetch failed for %s %s (%s -> %s): %s", symbol, timeframe.value, cur, nxt, exc)
            cur = nxt
        return total_upserted

    def backfill_all(self) -> None:
        start_dt = parse_datetime_param(self.config.cache.backfill_start)
        now_dt = datetime.now(timezone.utc)
        for sym in self.config.cache.backfill_symbols:
            for tf_str in self.config.cache.backfill_timeframes:
                if self._stop_event.is_set():
                    return
                try:
                    tf = TimeframeEnum(tf_str)
                except ValueError:
                    continue
                _, max_ts, _ = self.parquet_cache.get_bounds(sym, tf)
                fetch_from = (
                    datetime.fromtimestamp(max_ts - TIMEFRAME_SECONDS[tf] * 2, tz=timezone.utc)
                    if max_ts is not None
                    else start_dt
                )
                self._chunked_fetch_and_cache(sym, tf, fetch_from, now_dt)

    def incremental_sync(self) -> None:
        now_dt = datetime.now(timezone.utc)
        for sym in self.config.cache.backfill_symbols:
            for tf_str in self.config.cache.backfill_timeframes:
                if self._stop_event.is_set():
                    return
                try:
                    tf = TimeframeEnum(tf_str)
                except ValueError:
                    continue
                try:
                    # Fetch last 50 bars to update forming bar and any recent closed bars
                    df = self.worker.copy_rates_from_pos(sym, tf, 0, 50)
                    if not df.empty:
                        self.parquet_cache.upsert(sym, tf, df)
                        self.lru_cache.invalidate_prefix(f"rates:{sym}:{tf.value}")
                except Exception as exc:
                    logger.warning("Incremental sync failed for %s %s: %s", sym, tf.value, exc)
        self.last_sync_utc = int(now_dt.timestamp())

    def _check_watchdog(self) -> None:
        """Restart MT5 connection if no new tick for X minutes during market hours (Mon-Fri)."""
        now_dt = datetime.now(timezone.utc)
        # Market hours roughly Mon 00:00 .. Fri 21:00 UTC
        if now_dt.weekday() >= 5:
            return
        try:
            st = self.worker.health()
        except Exception as exc:
            self._send_alert(f"Health check error: {exc}")
            return

        if not st.get("terminal_connected"):
            self._send_alert("MT5 terminal disconnected; attempting reconnect.")
            try:
                self.worker.force_reconnect()
            except Exception as exc:
                logger.error("Watchdog reconnect failed: %s", exc)
            return

        last_tick = st.get("last_tick_utc")
        stale_sec = self.config.mt5.watchdog_stale_minutes * 60
        if last_tick is not None and (int(now_dt.timestamp()) - int(last_tick)) > stale_sec:
            msg = f"No new tick for >{self.config.mt5.watchdog_stale_minutes}m; forcing MT5 reconnect."
            logger.warning(msg)
            self._send_alert(msg)
            try:
                self.worker.force_reconnect()
            except Exception as exc:
                logger.error("Watchdog force_reconnect failed: %s", exc)

    def _run(self) -> None:
        if self.config.cache.backfill_on_startup:
            logger.info("Starting initial backfill...")
            self.backfill_all()
            logger.info("Initial backfill complete.")

        interval = max(5, self.config.cache.sync_interval_sec)
        while not self._stop_event.wait(interval):
            self.incremental_sync()
            self._check_watchdog()
