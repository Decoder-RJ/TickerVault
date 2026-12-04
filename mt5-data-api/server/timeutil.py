"""Timezone conversion utilities for MT5 broker server time <-> UTC <-> client tz.

MT5's Python API returns bar/tick timestamps as integer seconds where the
wall-clock value corresponds to the *broker server's local time*, encoded as if
it were UTC epoch. This module converts those broker-wall-clock timestamps into
true UTC Unix epochs and timezone-aware ISO8601 strings (never naive).
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone, tzinfo
from typing import Union
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


def resolve_tz(tz_spec: Union[str, int, float]) -> tzinfo:
    """Resolve an IANA timezone name or numeric UTC hour offset into a tzinfo."""
    if isinstance(tz_spec, (int, float)):
        return timezone(timedelta(hours=float(tz_spec)))
    spec = str(tz_spec).strip()
    if spec.upper() == "UTC" or spec.upper() == "Z":
        return timezone.utc
    # Support numeric strings like "+2", "-5", "2.5"
    try:
        hours = float(spec)
        return timezone(timedelta(hours=hours))
    except ValueError:
        pass
    try:
        return ZoneInfo(spec)
    except ZoneInfoNotFoundError as exc:
        raise ValueError(f"Unknown timezone: {tz_spec!r}") from exc


def parse_datetime_param(value: str, default_tz: str = "UTC") -> datetime:
    """Parse an ISO8601 date/datetime or unix timestamp string into UTC-aware datetime."""
    raw = value.strip()
    # Unix timestamp?
    if raw.isdigit():
        return datetime.fromtimestamp(int(raw), tz=timezone.utc)
    try:
        # Handle trailing 'Z'
        normalized = raw[:-1] + "+00:00" if raw.endswith("Z") else raw
        dt = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise ValueError(f"Invalid datetime format: {value!r}") from exc

    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=resolve_tz(default_tz))
    return dt.astimezone(timezone.utc)


def mt5_server_unix_to_utc_unix(
    mt5_server_unix: int, server_timezone: Union[str, int, float]
) -> int:
    """Convert an MT5 broker-wall-clock unix timestamp to true UTC unix timestamp."""
    server_tz = resolve_tz(server_timezone)
    # MT5 encodes server wall clock as UTC epoch
    wall_naive = datetime.fromtimestamp(int(mt5_server_unix), tz=timezone.utc).replace(tzinfo=None)
    server_aware = wall_naive.replace(tzinfo=server_tz)
    return int(server_aware.astimezone(timezone.utc).timestamp())


def mt5_server_msc_to_utc_msc(
    mt5_server_msc: int, server_timezone: Union[str, int, float]
) -> int:
    """Convert an MT5 broker-wall-clock millisecond timestamp to true UTC milliseconds."""
    sec, rem_ms = divmod(int(mt5_server_msc), 1000)
    utc_sec = mt5_server_unix_to_utc_unix(sec, server_timezone)
    return utc_sec * 1000 + rem_ms


def utc_dt_to_mt5_server_naive(
    dt_utc: datetime, server_timezone: Union[str, int, float]
) -> datetime:
    """Convert a UTC-aware datetime to the naive server-wall-clock datetime expected by MT5."""
    if dt_utc.tzinfo is None:
        dt_utc = dt_utc.replace(tzinfo=timezone.utc)
    server_tz = resolve_tz(server_timezone)
    server_dt = dt_utc.astimezone(server_tz)
    return server_dt.replace(tzinfo=None)


def format_utc_unix(utc_unix: int, target_tz: str = "UTC") -> str:
    """Format a UTC unix timestamp as a timezone-aware ISO8601 string."""
    tz = resolve_tz(target_tz)
    dt = datetime.fromtimestamp(int(utc_unix), tz=timezone.utc).astimezone(tz)
    return dt.isoformat()
