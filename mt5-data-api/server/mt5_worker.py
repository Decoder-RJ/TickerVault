"""Single-threaded MT5 Gateway Worker with auto-reconnect and MockMT5 backend.

MetaTrader5's Python API is NOT thread-safe and maintains a single IPC connection
to the terminal. Every MT5 call is serialized through a dedicated worker thread
via a Queue, ensuring 20+ concurrent HTTP requests never corrupt state or race.
"""

from __future__ import annotations

import concurrent.futures
import hashlib
import logging
import math
import queue
import threading
import time
from datetime import datetime, timezone
from typing import Any, Callable, Optional

import numpy as np
import pandas as pd

from server.config import MT5Settings
from server.models import TIMEFRAME_SECONDS, TickFlags, TimeframeEnum
from server.timeutil import (
    mt5_server_msc_to_utc_msc,
    mt5_server_unix_to_utc_unix,
    utc_dt_to_mt5_server_naive,
)

logger = logging.getLogger("mt5data.worker")


class MT5WorkerError(RuntimeError):
    """Base error raised by the MT5 gateway."""


class SymbolNotFoundError(MT5WorkerError):
    """Raised when a symbol does not exist on the MT5 terminal."""


class MT5DisconnectedError(MT5WorkerError):
    """Raised when the MT5 terminal is disconnected and reconnect failed."""


# ---------------------------------------------------------------------------
# Mock backend (runs on macOS/Linux/CI without MetaTrader5 installed)
# ---------------------------------------------------------------------------

_MOCK_SYMBOLS: dict[str, dict[str, Any]] = {
    "EURUSD": {
        "name": "EURUSD",
        "description": "Euro vs US Dollar",
        "digits": 5,
        "point": 0.00001,
        "contract_size": 100000.0,
        "spread": 8,
        "swap_long": -6.5,
        "swap_short": 1.2,
        "currency_base": "EUR",
        "currency_profit": "USD",
        "currency_margin": "EUR",
        "trade_mode": 4,
        "visible": True,
        "base_price": 1.08500,
        "vol": 0.0015,
    },
    "GBPUSD": {
        "name": "GBPUSD",
        "description": "Great Britain Pound vs US Dollar",
        "digits": 5,
        "point": 0.00001,
        "contract_size": 100000.0,
        "spread": 11,
        "swap_long": -3.2,
        "swap_short": -0.8,
        "currency_base": "GBP",
        "currency_profit": "USD",
        "currency_margin": "GBP",
        "trade_mode": 4,
        "visible": True,
        "base_price": 1.27000,
        "vol": 0.0018,
    },
    "USDJPY": {
        "name": "USDJPY",
        "description": "US Dollar vs Japanese Yen",
        "digits": 3,
        "point": 0.001,
        "contract_size": 100000.0,
        "spread": 9,
        "swap_long": 8.4,
        "swap_short": -14.1,
        "currency_base": "USD",
        "currency_profit": "JPY",
        "currency_margin": "USD",
        "trade_mode": 4,
        "visible": True,
        "base_price": 152.500,
        "vol": 0.18,
    },
    "XAUUSD": {
        "name": "XAUUSD",
        "description": "Gold vs US Dollar",
        "digits": 2,
        "point": 0.01,
        "contract_size": 100.0,
        "spread": 22,
        "swap_long": -18.5,
        "swap_short": 6.0,
        "currency_base": "XAU",
        "currency_profit": "USD",
        "currency_margin": "XAU",
        "trade_mode": 4,
        "visible": True,
        "base_price": 2350.00,
        "vol": 4.5,
    },
    "AUDUSD": {
        "name": "AUDUSD",
        "description": "Australian Dollar vs US Dollar",
        "digits": 5,
        "point": 0.00001,
        "contract_size": 100000.0,
        "spread": 10,
        "swap_long": -2.1,
        "swap_short": -1.4,
        "currency_base": "AUD",
        "currency_profit": "USD",
        "currency_margin": "AUD",
        "trade_mode": 4,
        "visible": False,
        "base_price": 0.65500,
        "vol": 0.0014,
    },
}


def _symbol_seed(symbol: str) -> int:
    digest = hashlib.sha256(symbol.encode("utf-8")).digest()
    return int.from_bytes(digest[:4], "big")


class MockMT5Backend:
    """Deterministic synthetic MT5 backend for macOS development and testing."""

    def __init__(self, settings: MT5Settings) -> None:
        self.settings = settings
        self.connected = False
        self.account_server = "MockBroker-Demo"
        self._last_tick_utc = int(time.time())

    def initialize(self) -> bool:
        self.connected = True
        self._last_tick_utc = int(time.time())
        return True

    def shutdown(self) -> None:
        self.connected = False

    def is_connected(self) -> bool:
        return self.connected

    def get_status(self) -> dict[str, Any]:
        self._last_tick_utc = int(time.time())
        return {
            "terminal_connected": self.connected,
            "account_server": self.account_server if self.connected else None,
            "last_tick_utc": self._last_tick_utc if self.connected else None,
        }

    def symbols_get(self, group: Optional[str] = None, only_visible: bool = False) -> list[dict[str, Any]]:
        import fnmatch

        items = list(_MOCK_SYMBOLS.values())
        if only_visible:
            items = [s for s in items if s["visible"]]
        if group:
            patterns = [p.strip() for p in group.split(",") if p.strip()]
            matched = []
            for s in items:
                if any(fnmatch.fnmatch(s["name"], pat) for pat in patterns):
                    matched.append(s)
            items = matched
        return [
            {k: v for k, v in s.items() if k not in ("base_price", "vol")}
            for s in items
        ]

    def symbol_info(self, symbol: str) -> dict[str, Any]:
        if symbol not in _MOCK_SYMBOLS:
            raise SymbolNotFoundError(f"Symbol {symbol!r} not found")
        s = _MOCK_SYMBOLS[symbol]
        return {k: v for k, v in s.items() if k not in ("base_price", "vol")}

    def _generate_bars(
        self, symbol: str, timeframe: TimeframeEnum, start_utc: int, end_utc: int
    ) -> pd.DataFrame:
        if symbol not in _MOCK_SYMBOLS:
            raise SymbolNotFoundError(f"Symbol {symbol!r} not found")
        meta = _MOCK_SYMBOLS[symbol]
        tf_sec = TIMEFRAME_SECONDS[timeframe]
        first_bar = (start_utc // tf_sec) * tf_sec
        if first_bar < start_utc:
            first_bar += tf_sec
        if end_utc < first_bar:
            return pd.DataFrame(
                columns=[
                    "time_unix", "open", "high", "low", "close",
                    "tick_volume", "spread", "real_volume",
                ]
            )

        times = np.arange(first_bar, end_utc + 1, tf_sec, dtype=np.int64)
        # Skip Saturday/Sunday bars for realistic FX weekend gaps (except W1/MN1)
        if timeframe not in (TimeframeEnum.W1, TimeframeEnum.MN1):
            weekdays = ((times // 86400) + 3) % 7  # 1970-01-01 was Thursday (3)
            # Keep Mon(0)..Fri(4) and Sun(6) >= 22:00 UTC
            hour_in_day = (times % 86400) // 3600
            keep = (weekdays < 5) | ((weekdays == 6) & (hour_in_day >= 22))
            times = times[keep]

        if len(times) == 0:
            return pd.DataFrame(
                columns=[
                    "time_unix", "open", "high", "low", "close",
                    "tick_volume", "spread", "real_volume",
                ]
            )

        seed = _symbol_seed(symbol)
        digits = meta["digits"]
        base = meta["base_price"]
        vol = meta["vol"]

        # Deterministic smooth random walk + sinusoid based on timestamp
        phase = (times / tf_sec) * 0.05 + (seed % 100)
        closes = np.round(base + vol * 5.0 * np.sin(phase) + vol * np.cos(phase * 0.37), digits)
        opens = np.roll(closes, 1)
        opens[0] = np.round(closes[0] - vol * 0.2, digits)
        wicks = np.abs(np.sin(phase * 1.7)) * vol * 0.8 + meta["point"] * 5
        highs = np.round(np.maximum(opens, closes) + wicks, digits)
        lows = np.round(np.minimum(opens, closes) - wicks, digits)
        tick_vol = (100 + (np.abs(np.sin(phase * 2.3)) * 900)).astype(np.int64)
        spread = np.full(len(times), meta["spread"], dtype=np.int64)
        real_vol = tick_vol * 10

        return pd.DataFrame(
            {
                "time_unix": times,
                "open": opens,
                "high": highs,
                "low": lows,
                "close": closes,
                "tick_volume": tick_vol,
                "spread": spread,
                "real_volume": real_vol,
            }
        )

    def copy_rates_range(
        self, symbol: str, timeframe: TimeframeEnum, start_utc: datetime, end_utc: datetime
    ) -> pd.DataFrame:
        now_utc = int(time.time())
        end_ts = min(int(end_utc.timestamp()), now_utc)
        start_ts = int(start_utc.timestamp())
        return self._generate_bars(symbol, timeframe, start_ts, end_ts)

    def copy_rates_from_pos(
        self, symbol: str, timeframe: TimeframeEnum, start_pos: int, count: int
    ) -> pd.DataFrame:
        if symbol not in _MOCK_SYMBOLS:
            raise SymbolNotFoundError(f"Symbol {symbol!r} not found")
        tf_sec = TIMEFRAME_SECONDS[timeframe]
        now_utc = int(time.time())
        current_bar = (now_utc // tf_sec) * tf_sec
        end_ts = current_bar - start_pos * tf_sec
        # Over-generate slightly to account for weekend skips, then take tail(count)
        lookback_bars = int(count * 1.6) + 20
        start_ts = end_ts - lookback_bars * tf_sec
        df = self._generate_bars(symbol, timeframe, start_ts, end_ts)
        if len(df) > count:
            df = df.iloc[-count:].reset_index(drop=True)
        return df

    def copy_ticks_range(
        self,
        symbol: str,
        start_utc: datetime,
        end_utc: datetime,
        flags: TickFlags,
    ) -> pd.DataFrame:
        if symbol not in _MOCK_SYMBOLS:
            raise SymbolNotFoundError(f"Symbol {symbol!r} not found")
        meta = _MOCK_SYMBOLS[symbol]
        start_ms = int(start_utc.timestamp() * 1000)
        end_ms = min(int(end_utc.timestamp() * 1000), int(time.time() * 1000))
        if end_ms <= start_ms:
            return pd.DataFrame(
                columns=["time_unix", "time_msc", "bid", "ask", "last", "volume", "flags", "volume_real"]
            )
        # Generate ticks every 500ms up to reasonable count
        step_ms = max(500, (end_ms - start_ms) // 20000)
        times_msc = np.arange(start_ms, end_ms + 1, step_ms, dtype=np.int64)
        times_sec = times_msc // 1000
        digits = meta["digits"]
        spread_px = meta["spread"] * meta["point"]
        phase = (times_msc / 10000.0) + (_symbol_seed(symbol) % 50)
        bids = np.round(meta["base_price"] + meta["vol"] * np.sin(phase), digits)
        asks = np.round(bids + spread_px, digits)
        lasts = np.round((bids + asks) / 2.0, digits)
        vols = np.full(len(times_msc), 1, dtype=np.int64)
        tick_flags = np.full(len(times_msc), 6 if flags == TickFlags.TRADE else 2, dtype=np.int64)
        return pd.DataFrame(
            {
                "time_unix": times_sec,
                "time_msc": times_msc,
                "bid": bids,
                "ask": asks,
                "last": lasts,
                "volume": vols,
                "flags": tick_flags,
                "volume_real": vols.astype(np.float64),
            }
        )


# ---------------------------------------------------------------------------
# Real MetaTrader5 backend (Windows VPS)
# ---------------------------------------------------------------------------

class RealMT5Backend:
    """Official MetaTrader5 Python package backend for Windows VPS."""

    def __init__(self, settings: MT5Settings) -> None:
        self.settings = settings
        self._mt5: Any = None
        self._tf_map: dict[TimeframeEnum, int] = {}
        self._flag_map: dict[TickFlags, int] = {}

    def _import_mt5(self) -> Any:
        if self._mt5 is None:
            import MetaTrader5 as mt5  # type: ignore[import-not-found]

            self._mt5 = mt5
            self._tf_map = {
                TimeframeEnum.M1: mt5.TIMEFRAME_M1,
                TimeframeEnum.M5: mt5.TIMEFRAME_M5,
                TimeframeEnum.M15: mt5.TIMEFRAME_M15,
                TimeframeEnum.M30: mt5.TIMEFRAME_M30,
                TimeframeEnum.H1: mt5.TIMEFRAME_H1,
                TimeframeEnum.H4: mt5.TIMEFRAME_H4,
                TimeframeEnum.D1: mt5.TIMEFRAME_D1,
                TimeframeEnum.W1: mt5.TIMEFRAME_W1,
                TimeframeEnum.MN1: mt5.TIMEFRAME_MN1,
            }
            self._flag_map = {
                TickFlags.ALL: mt5.COPY_TICKS_ALL,
                TickFlags.INFO: mt5.COPY_TICKS_INFO,
                TickFlags.TRADE: mt5.COPY_TICKS_TRADE,
            }
        return self._mt5

    def initialize(self) -> bool:
        mt5 = self._import_mt5()
        kwargs: dict[str, Any] = {}
        if self.settings.path:
            kwargs["path"] = self.settings.path
        if self.settings.login is not None:
            kwargs["login"] = self.settings.login
        if self.settings.password:
            kwargs["password"] = self.settings.password
        if self.settings.server:
            kwargs["server"] = self.settings.server

        ok = mt5.initialize(**kwargs)
        if not ok:
            err = mt5.last_error()
            logger.error("mt5.initialize() failed: %s", err)
            return False
        info = mt5.terminal_info()
        if info is None or not getattr(info, "connected", False):
            logger.warning("MT5 initialized but terminal not connected yet")
            return False
        return True

    def shutdown(self) -> None:
        if self._mt5 is not None:
            self._mt5.shutdown()

    def is_connected(self) -> bool:
        if self._mt5 is None:
            return False
        info = self._mt5.terminal_info()
        return info is not None and bool(getattr(info, "connected", False))

    def get_status(self) -> dict[str, Any]:
        if self._mt5 is None:
            return {"terminal_connected": False, "account_server": None, "last_tick_utc": None}
        t_info = self._mt5.terminal_info()
        connected = t_info is not None and bool(getattr(t_info, "connected", False))
        a_info = self._mt5.account_info() if connected else None
        # Only expose server name, NEVER login/balance/password
        server_name = getattr(a_info, "server", None) if a_info is not None else None
        last_tick_utc: Optional[int] = None
        if connected:
            for sym in ("EURUSD", "XAUUSD", "USDJPY"):
                tick = self._mt5.symbol_info_tick(sym)
                if tick is not None and getattr(tick, "time", 0) > 0:
                    last_tick_utc = mt5_server_unix_to_utc_unix(
                        int(tick.time), self.settings.server_timezone
                    )
                    break
        return {
            "terminal_connected": connected,
            "account_server": server_name,
            "last_tick_utc": last_tick_utc,
        }

    def symbols_get(self, group: Optional[str] = None, only_visible: bool = False) -> list[dict[str, Any]]:
        mt5 = self._import_mt5()
        raw = mt5.symbols_get(group=group) if group else mt5.symbols_get()
        if raw is None:
            return []
        result = []
        for s in raw:
            if only_visible and not getattr(s, "visible", True):
                continue
            result.append(self._symbol_to_dict(s))
        return result

    def symbol_info(self, symbol: str) -> dict[str, Any]:
        mt5 = self._import_mt5()
        mt5.symbol_select(symbol, True)
        s = mt5.symbol_info(symbol)
        if s is None:
            raise SymbolNotFoundError(f"Symbol {symbol!r} not found in MT5")
        return self._symbol_to_dict(s, full=True)

    @staticmethod
    def _symbol_to_dict(s: Any, full: bool = False) -> dict[str, Any]:
        base = {
            "name": s.name,
            "description": getattr(s, "description", ""),
            "digits": int(s.digits),
            "point": float(s.point),
            "contract_size": float(getattr(s, "trade_contract_size", 0.0)),
            "spread": int(s.spread),
            "swap_long": float(getattr(s, "swap_long", 0.0)),
            "swap_short": float(getattr(s, "swap_short", 0.0)),
            "currency_base": getattr(s, "currency_base", ""),
            "currency_profit": getattr(s, "currency_profit", ""),
            "trade_mode": int(getattr(s, "trade_mode", 0)),
            "visible": bool(getattr(s, "visible", True)),
        }
        if full:
            for extra in (
                "bid", "ask", "volume_min", "volume_max", "volume_step",
                "stops_level", "freeze_level", "currency_margin",
                "trade_tick_value", "trade_tick_size", "swap_mode",
            ):
                if hasattr(s, extra):
                    base[extra] = getattr(s, extra)
        return base

    def _rates_array_to_df(self, rates: Any) -> pd.DataFrame:
        if rates is None or len(rates) == 0:
            return pd.DataFrame(
                columns=[
                    "time_unix", "open", "high", "low", "close",
                    "tick_volume", "spread", "real_volume",
                ]
            )
        df = pd.DataFrame(rates)
        df["time_unix"] = [
            mt5_server_unix_to_utc_unix(int(t), self.settings.server_timezone)
            for t in df["time"].to_numpy()
        ]
        return df[
            [
                "time_unix", "open", "high", "low", "close",
                "tick_volume", "spread", "real_volume",
            ]
        ]

    def copy_rates_range(
        self, symbol: str, timeframe: TimeframeEnum, start_utc: datetime, end_utc: datetime
    ) -> pd.DataFrame:
        mt5 = self._import_mt5()
        mt5.symbol_select(symbol, True)
        if mt5.symbol_info(symbol) is None:
            raise SymbolNotFoundError(f"Symbol {symbol!r} not found")
        dt_from = utc_dt_to_mt5_server_naive(start_utc, self.settings.server_timezone)
        dt_to = utc_dt_to_mt5_server_naive(end_utc, self.settings.server_timezone)
        rates = mt5.copy_rates_range(symbol, self._tf_map[timeframe], dt_from, dt_to)
        return self._rates_array_to_df(rates)

    def copy_rates_from_pos(
        self, symbol: str, timeframe: TimeframeEnum, start_pos: int, count: int
    ) -> pd.DataFrame:
        mt5 = self._import_mt5()
        mt5.symbol_select(symbol, True)
        if mt5.symbol_info(symbol) is None:
            raise SymbolNotFoundError(f"Symbol {symbol!r} not found")
        rates = mt5.copy_rates_from_pos(symbol, self._tf_map[timeframe], start_pos, count)
        return self._rates_array_to_df(rates)

    def copy_ticks_range(
        self,
        symbol: str,
        start_utc: datetime,
        end_utc: datetime,
        flags: TickFlags,
    ) -> pd.DataFrame:
        mt5 = self._import_mt5()
        mt5.symbol_select(symbol, True)
        if mt5.symbol_info(symbol) is None:
            raise SymbolNotFoundError(f"Symbol {symbol!r} not found")
        dt_from = utc_dt_to_mt5_server_naive(start_utc, self.settings.server_timezone)
        dt_to = utc_dt_to_mt5_server_naive(end_utc, self.settings.server_timezone)
        ticks = mt5.copy_ticks_range(symbol, dt_from, dt_to, self._flag_map[flags])
        if ticks is None or len(ticks) == 0:
            return pd.DataFrame(
                columns=["time_unix", "time_msc", "bid", "ask", "last", "volume", "flags", "volume_real"]
            )
        df = pd.DataFrame(ticks)
        df["time_msc"] = [
            mt5_server_msc_to_utc_msc(int(m), self.settings.server_timezone)
            for m in df["time_msc"].to_numpy()
        ]
        df["time_unix"] = df["time_msc"] // 1000
        return df[["time_unix", "time_msc", "bid", "ask", "last", "volume", "flags", "volume_real"]]


# ---------------------------------------------------------------------------
# Single-threaded MT5 Worker Gateway
# ---------------------------------------------------------------------------

class MT5Worker:
    """Dedicated single-thread executor for all MT5 operations with auto-reconnect."""

    def __init__(self, settings: MT5Settings) -> None:
        self.settings = settings
        self.backend_name = settings.backend.lower()
        self._backend: Any = (
            MockMT5Backend(settings)
            if self.backend_name == "mock"
            else RealMT5Backend(settings)
        )
        self._queue: queue.Queue[
            Optional[tuple[Callable[..., Any], tuple[Any, ...], dict[str, Any], concurrent.futures.Future[Any]]]
        ] = queue.Queue()
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._started_at = time.monotonic()
        self.reconnect_count = 0
        self.last_error: Optional[str] = None
        self._last_reconnect_attempt = 0.0
        self._backoff = settings.reconnect_base_delay_sec

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._run_loop, name="mt5-worker", daemon=True)
        self._thread.start()
        # Trigger initial connection synchronously
        self.call(self._ensure_connected)

    def stop(self) -> None:
        self._stop_event.set()
        self._queue.put(None)
        if self._thread is not None:
            self._thread.join(timeout=5.0)
            self._thread = None

    def uptime_sec(self) -> float:
        return round(time.monotonic() - self._started_at, 2)

    def _ensure_connected(self) -> bool:
        if self._backend.is_connected():
            self._backoff = self.settings.reconnect_base_delay_sec
            return True

        now = time.monotonic()
        if now - self._last_reconnect_attempt < self._backoff:
            raise MT5DisconnectedError(
                f"MT5 disconnected; next reconnect in {self._backoff - (now - self._last_reconnect_attempt):.1f}s"
            )

        self._last_reconnect_attempt = now
        self.reconnect_count += 1
        logger.info("Attempting MT5 initialize (attempt #%d)...", self.reconnect_count)
        try:
            ok = self._backend.initialize()
            if ok:
                self._backoff = self.settings.reconnect_base_delay_sec
                self.last_error = None
                logger.info("MT5 connected successfully.")
                return True
            self.last_error = "mt5.initialize() returned False"
        except Exception as exc:
            self.last_error = str(exc)
            logger.exception("MT5 initialize error: %s", exc)

        self._backoff = min(self._backoff * 2.0, self.settings.reconnect_max_delay_sec)
        raise MT5DisconnectedError(self.last_error or "MT5 connection failed")

    def _run_loop(self) -> None:
        logger.info("MT5 worker thread started (backend=%s)", self.backend_name)
        while not self._stop_event.is_set():
            item = self._queue.get()
            if item is None:
                break
            fn, args, kwargs, fut = item
            if fut.set_running_or_notify_cancel():
                try:
                    res = fn(*args, **kwargs)
                    fut.set_result(res)
                except Exception as exc:
                    fut.set_exception(exc)
        try:
            self._backend.shutdown()
        except Exception:
            pass
        logger.info("MT5 worker thread stopped")

    def call(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        fut: concurrent.futures.Future[Any] = concurrent.futures.Future()
        self._queue.put((fn, args, kwargs, fut))
        return fut.result(timeout=self.settings.request_timeout_sec)

    # Public thread-safe API methods ----------------------------------------

    def health(self) -> dict[str, Any]:
        def _op() -> dict[str, Any]:
            if not self._backend.is_connected():
                try:
                    self._ensure_connected()
                except MT5DisconnectedError:
                    pass
            st = self._backend.get_status()
            st["reconnect_count"] = self.reconnect_count
            st["last_error"] = self.last_error
            st["uptime_sec"] = self.uptime_sec()
            st["backend"] = self.backend_name
            return st

        return self.call(_op)

    def force_reconnect(self) -> bool:
        def _op() -> bool:
            self._backend.shutdown()
            self._last_reconnect_attempt = 0.0
            self._backoff = self.settings.reconnect_base_delay_sec
            return self._ensure_connected()

        return self.call(_op)

    def symbols_get(self, group: Optional[str] = None, only_visible: bool = False) -> list[dict[str, Any]]:
        def _op() -> list[dict[str, Any]]:
            self._ensure_connected()
            return self._backend.symbols_get(group=group, only_visible=only_visible)

        return self.call(_op)

    def symbol_info(self, symbol: str) -> dict[str, Any]:
        def _op() -> dict[str, Any]:
            self._ensure_connected()
            return self._backend.symbol_info(symbol)

        return self.call(_op)

    def copy_rates_range(
        self, symbol: str, timeframe: TimeframeEnum, start_utc: datetime, end_utc: datetime
    ) -> pd.DataFrame:
        def _op() -> pd.DataFrame:
            self._ensure_connected()
            return self._backend.copy_rates_range(symbol, timeframe, start_utc, end_utc)

        return self.call(_op)

    def copy_rates_from_pos(
        self, symbol: str, timeframe: TimeframeEnum, start_pos: int, count: int
    ) -> pd.DataFrame:
        def _op() -> pd.DataFrame:
            self._ensure_connected()
            return self._backend.copy_rates_from_pos(symbol, timeframe, start_pos, count)

        return self.call(_op)

    def copy_ticks_range(
        self, symbol: str, start_utc: datetime, end_utc: datetime, flags: TickFlags
    ) -> pd.DataFrame:
        def _op() -> pd.DataFrame:
            self._ensure_connected()
            return self._backend.copy_ticks_range(symbol, start_utc, end_utc, flags)

        return self.call(_op)
