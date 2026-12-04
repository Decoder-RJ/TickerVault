"""Pytest fixtures for MT5 Data API tests (using MockMT5 backend)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

# Ensure server/ and client/ are importable
ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "client") not in sys.path:
    sys.path.insert(0, str(ROOT / "client"))

from server.config import (
    AppConfig,
    CacheSettings,
    LimitsSettings,
    MT5Settings,
    SecuritySettings,
    ServerSettings,
)
from server.main import create_app


@pytest.fixture()
def test_app_env(tmp_path: Path):
    """Create an isolated FastAPI app with MockMT5 backend and a registered test API key."""
    cfg = AppConfig(
        server=ServerSettings(
            log_dir=str(tmp_path / "logs"),
            ip_allowlist=[],
        ),
        mt5=MT5Settings(
            backend="mock",
            server_timezone="Europe/Helsinki",
            max_bars_per_call=5000,
        ),
        cache=CacheSettings(
            data_dir=str(tmp_path / "parquet"),
            lru_max_entries=64,
            sync_interval_sec=60,
            backfill_on_startup=False,
        ),
        limits=LimitsSettings(
            max_rates_rows=50000,
            max_ticks_rows=1000,
            default_ticks_limit=200,
            max_batch_items=10,
            max_multi_symbols=10,
            max_date_range_days=3650,
        ),
        security=SecuritySettings(
            key_db_path=str(tmp_path / "api_keys.db"),
            api_key_pepper="test-pepper-123456",
            default_rate_limit_per_min=1000,
            fail2ban_max_attempts=5,
            fail2ban_window_sec=60,
            fail2ban_ban_sec=120,
        ),
    )
    app = create_app(cfg)
    raw_key = "mt5d_test_key_abcdefghijklmnopqrstuvwxyz"
    app.state.ctx.key_store.register_known_key("test-client", raw_key, rate_limit_per_min=1000)
    with TestClient(app) as client:
        yield app, client, raw_key, cfg
