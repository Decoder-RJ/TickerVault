"""Tests for the macOS Python client library (mt5data_client) using ASGI/TestClient transport."""

from __future__ import annotations

import httpx
import pandas as pd
import pytest

from mt5data_client import (
    AuthError,
    MT5Data,
    RateLimitError,
    SymbolNotFound,
)


class _TestClientTransport(httpx.BaseTransport):
    """Adapts FastAPI TestClient to httpx.BaseTransport so MT5Data can call the app in-process."""

    def __init__(self, tc) -> None:
        self.tc = tc

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        resp = self.tc.request(
            method=request.method,
            url=str(request.url),
            headers=dict(request.headers),
            content=request.content,
        )
        headers = {
            k: v
            for k, v in resp.headers.items()
            if k.lower() not in ("content-encoding", "content-length")
        }
        return httpx.Response(
            status_code=resp.status_code,
            headers=headers,
            content=resp.content,
        )


def test_client_rates_multi_ticks_cache_and_errors(test_app_env, tmp_path):
    app, tc, raw_key, _ = test_app_env
    transport = _TestClientTransport(tc)

    with MT5Data(
        base_url="http://testserver",
        api_key=raw_key,
        cache_dir=str(tmp_path / "mac_cache"),
        show_progress=False,
        transport=transport,
    ) as api:
        h = api.health()
        assert h["terminal_connected"] is True

        syms = api.symbols(group="*USD*")
        assert len(syms) >= 4

        df = api.rates("EURUSD", "H1", start="2024-01-02", end="2024-01-10")
        assert isinstance(df.index, pd.DatetimeIndex)
        assert str(df.index.tz) == "UTC"
        assert {"open", "high", "low", "close", "tick_volume"}.issubset(df.columns)

        # Second call hits local Mac disk cache
        df_cached = api.rates("EURUSD", "H1", start="2024-01-02", end="2024-01-10")
        assert len(df_cached) == len(df)

        # Multi-symbol wide close matrix
        closes = api.multi(["EURUSD", "GBPUSD", "XAUUSD"], "D1", start="2024-01-01", end="2024-01-15")
        assert "EURUSD" in closes.columns
        assert "XAUUSD" in closes.columns

        # Ticks auto-pagination
        ticks = api.ticks("XAUUSD", start="2024-05-01T00:00:00Z", end="2024-05-01T00:30:00Z", limit_per_page=100)
        assert not ticks.empty
        assert isinstance(ticks.index, pd.DatetimeIndex)

        # SymbolNotFound
        with pytest.raises(SymbolNotFound):
            api.symbol("NONEXISTENT_XYZ")

    # AuthError
    with MT5Data("http://testserver", "bad-key", transport=transport) as bad_api:
        with pytest.raises(AuthError):
            bad_api.symbols()

    # RateLimitError
    rl_key = "mt5d_client_rl_test_key"
    app.state.ctx.key_store.register_known_key("rl-client", rl_key, rate_limit_per_min=1)
    with MT5Data("http://testserver", rl_key, transport=transport) as rl_api:
        rl_api.symbols()
        with pytest.raises(RateLimitError):
            rl_api.symbols()
