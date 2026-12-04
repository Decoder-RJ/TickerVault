"""Configuration loader combining config.yaml and environment variables (.env)."""

from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path
from typing import Any, Optional, Union

import yaml
from dotenv import load_dotenv
from pydantic import BaseModel, Field


class ServerSettings(BaseModel):
    host: str = "127.0.0.1"
    port: int = 8000
    workers: int = 1
    cors_enabled: bool = False
    cors_origins: list[str] = Field(default_factory=list)
    ip_allowlist: list[str] = Field(default_factory=list)
    log_dir: str = "./logs"
    log_level: str = "INFO"


class MT5Settings(BaseModel):
    backend: str = "mt5"  # "mt5" or "mock"
    server_timezone: Union[str, int, float] = "Europe/Helsinki"
    max_bars_per_call: int = 50000
    reconnect_base_delay_sec: float = 1.0
    reconnect_max_delay_sec: float = 60.0
    request_timeout_sec: float = 30.0
    watchdog_stale_minutes: int = 15
    login: Optional[int] = None
    password: Optional[str] = None
    server: Optional[str] = None
    path: Optional[str] = None


class CacheSettings(BaseModel):
    data_dir: str = "./data/parquet"
    lru_max_entries: int = 256
    sync_interval_sec: int = 60
    backfill_on_startup: bool = True
    backfill_start: str = "2020-01-01T00:00:00Z"
    backfill_symbols: list[str] = Field(default_factory=lambda: ["EURUSD", "GBPUSD", "USDJPY", "XAUUSD"])
    backfill_timeframes: list[str] = Field(default_factory=lambda: ["M1", "M5", "M15", "H1", "H4", "D1"])


class LimitsSettings(BaseModel):
    max_rates_rows: int = 100000
    max_ticks_rows: int = 50000
    default_ticks_limit: int = 10000
    max_batch_items: int = 25
    max_multi_symbols: int = 20
    max_date_range_days: int = 3650


class SecuritySettings(BaseModel):
    key_db_path: str = "./data/api_keys.db"
    api_key_pepper: str = "dev-insecure-pepper-change-in-prod"
    bootstrap_api_key: Optional[str] = None
    default_rate_limit_per_min: int = 120
    fail2ban_max_attempts: int = 10
    fail2ban_window_sec: int = 300
    fail2ban_ban_sec: int = 900
    symbol_whitelist: list[str] = Field(default_factory=list)


class AlertingSettings(BaseModel):
    webhook_url: str = ""
    cooldown_sec: int = 300


class AppConfig(BaseModel):
    server: ServerSettings = Field(default_factory=ServerSettings)
    mt5: MT5Settings = Field(default_factory=MT5Settings)
    cache: CacheSettings = Field(default_factory=CacheSettings)
    limits: LimitsSettings = Field(default_factory=LimitsSettings)
    security: SecuritySettings = Field(default_factory=SecuritySettings)
    alerting: AlertingSettings = Field(default_factory=AlertingSettings)


def load_config(config_path: Optional[str] = None) -> AppConfig:
    """Load config.yaml and merge environment variables."""
    load_dotenv(override=False)

    path = Path(config_path or os.getenv("CONFIG_PATH", "config.yaml"))
    raw: dict[str, Any] = {}
    if path.exists():
        with path.open("r", encoding="utf-8") as f:
            loaded = yaml.safe_load(f)
            if isinstance(loaded, dict):
                raw = loaded

    cfg = AppConfig.model_validate(raw)

    # Environment overrides
    if env_backend := os.getenv("MT5_BACKEND"):
        cfg.mt5.backend = env_backend.strip().lower()
    if env_tz := os.getenv("MT5_SERVER_TIMEZONE"):
        try:
            cfg.mt5.server_timezone = float(env_tz)
        except ValueError:
            cfg.mt5.server_timezone = env_tz.strip()
    if env_login := os.getenv("MT5_LOGIN"):
        try:
            cfg.mt5.login = int(env_login)
        except ValueError:
            pass
    if env_pw := os.getenv("MT5_PASSWORD"):
        cfg.mt5.password = env_pw
    if env_srv := os.getenv("MT5_SERVER"):
        cfg.mt5.server = env_srv
    if env_path := os.getenv("MT5_PATH"):
        cfg.mt5.path = env_path
    if env_pepper := os.getenv("API_KEY_PEPPER"):
        cfg.security.api_key_pepper = env_pepper
    if env_bootstrap := os.getenv("BOOTSTRAP_API_KEY"):
        cfg.security.bootstrap_api_key = env_bootstrap.strip()
    if env_key_db := os.getenv("KEY_DB_PATH"):
        cfg.security.key_db_path = env_key_db
    if env_data_dir := os.getenv("CACHE_DATA_DIR"):
        cfg.cache.data_dir = env_data_dir
    if env_webhook := os.getenv("ALERT_WEBHOOK_URL"):
        cfg.alerting.webhook_url = env_webhook

    return cfg


@lru_cache(maxsize=1)
def get_config() -> AppConfig:
    """Cached singleton config accessor."""
    return load_config()
