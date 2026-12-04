"""Pydantic models, enums, and input validation schemas."""

from __future__ import annotations

import re
from enum import Enum
from typing import Any, Optional

from pydantic import BaseModel, Field, field_validator

SYMBOL_PATTERN = re.compile(r"^[A-Za-z0-9._#\-]{1,32}$")


class TimeframeEnum(str, Enum):
    M1 = "M1"
    M5 = "M5"
    M15 = "M15"
    M30 = "M30"
    H1 = "H1"
    H4 = "H4"
    D1 = "D1"
    W1 = "W1"
    MN1 = "MN1"


TIMEFRAME_SECONDS: dict[TimeframeEnum, int] = {
    TimeframeEnum.M1: 60,
    TimeframeEnum.M5: 300,
    TimeframeEnum.M15: 900,
    TimeframeEnum.M30: 1800,
    TimeframeEnum.H1: 3600,
    TimeframeEnum.H4: 14400,
    TimeframeEnum.D1: 86400,
    TimeframeEnum.W1: 604800,
    TimeframeEnum.MN1: 2592000,
}


class OutputFormat(str, Enum):
    json = "json"
    csv = "csv"
    parquet = "parquet"


class TickFlags(str, Enum):
    ALL = "ALL"
    INFO = "INFO"
    TRADE = "TRADE"


def validate_symbol_name(symbol: str, whitelist: Optional[list[str]] = None) -> str:
    """Validate symbol format and optional regex whitelist."""
    cleaned = symbol.strip()
    if not SYMBOL_PATTERN.match(cleaned):
        raise ValueError(f"Invalid symbol format: {symbol!r}")
    if whitelist:
        if not any(re.fullmatch(pattern, cleaned) for pattern in whitelist):
            raise ValueError(f"Symbol {cleaned!r} is not in the configured whitelist")
    return cleaned


class HealthResponse(BaseModel):
    status: str
    backend: str
    terminal_connected: bool
    account_server: Optional[str] = None
    last_tick_time: Optional[str] = None
    uptime_sec: float
    version: str
    reconnect_count: int = 0
    last_error: Optional[str] = None


class SymbolSummary(BaseModel):
    name: str
    description: str = ""
    digits: int
    point: float
    contract_size: float
    spread: int
    swap_long: float
    swap_short: float
    currency_base: str = ""
    currency_profit: str = ""
    trade_mode: int
    visible: bool = True


class RateBar(BaseModel):
    time: str
    time_unix: int
    open: float
    high: float
    low: float
    close: float
    tick_volume: int
    spread: int
    real_volume: int
    is_complete: bool = True


class QualityReport(BaseModel):
    total_rows: int
    duplicates_dropped: int = 0
    ohlc_violations_fixed: int = 0
    expected_weekend_gaps: int = 0
    unexpected_gaps: int = 0
    gap_details: list[dict[str, Any]] = Field(default_factory=list)


class RatesResponse(BaseModel):
    symbol: str
    timeframe: TimeframeEnum
    timezone: str
    count: int
    cached: bool = False
    quality: Optional[QualityReport] = None
    data: list[RateBar]


class TickRecord(BaseModel):
    time: str
    time_unix: int
    time_msc: int
    bid: float
    ask: float
    last: float
    volume: int
    flags: int
    volume_real: float = 0.0


class TicksResponse(BaseModel):
    symbol: str
    timezone: str
    flags: TickFlags
    count: int
    has_more: bool
    next_cursor: Optional[str] = None
    data: list[TickRecord]


class BatchRateItem(BaseModel):
    symbol: str
    timeframe: TimeframeEnum
    start: Optional[str] = None
    end: Optional[str] = None
    count: Optional[int] = Field(default=None, ge=1, le=100000)

    @field_validator("symbol")
    @classmethod
    def check_symbol(cls, v: str) -> str:
        return validate_symbol_name(v)


class BatchRatesRequest(BaseModel):
    items: list[BatchRateItem] = Field(..., min_length=1, max_length=25)
    tz: str = "UTC"
    include_quality: bool = False


class BatchRatesResponse(BaseModel):
    timezone: str
    results: list[RatesResponse]
