"""Tests for broker server timezone <-> UTC <-> client timezone conversions."""

from datetime import datetime, timezone

import pytest

from server.timeutil import (
    format_utc_unix,
    mt5_server_msc_to_utc_msc,
    mt5_server_unix_to_utc_unix,
    parse_datetime_param,
    utc_dt_to_mt5_server_naive,
)


def test_winter_eet_to_utc():
    # 2024-01-15 10:00:00 EET (UTC+2) -> 2024-01-15 08:00:00 UTC
    mt5_fake_unix = int(datetime(2024, 1, 15, 10, 0, 0, tzinfo=timezone.utc).timestamp())
    utc_unix = mt5_server_unix_to_utc_unix(mt5_fake_unix, "Europe/Helsinki")
    expected_utc = int(datetime(2024, 1, 15, 8, 0, 0, tzinfo=timezone.utc).timestamp())
    assert utc_unix == expected_utc
    assert format_utc_unix(utc_unix, "UTC") == "2024-01-15T08:00:00+00:00"
    assert format_utc_unix(utc_unix, "Europe/Helsinki") == "2024-01-15T10:00:00+02:00"


def test_summer_eest_dst_to_utc():
    # 2024-07-15 10:00:00 EEST (UTC+3) -> 2024-07-15 07:00:00 UTC
    mt5_fake_unix = int(datetime(2024, 7, 15, 10, 0, 0, tzinfo=timezone.utc).timestamp())
    utc_unix = mt5_server_unix_to_utc_unix(mt5_fake_unix, "Europe/Helsinki")
    expected_utc = int(datetime(2024, 7, 15, 7, 0, 0, tzinfo=timezone.utc).timestamp())
    assert utc_unix == expected_utc
    assert format_utc_unix(utc_unix, "Europe/Helsinki") == "2024-07-15T10:00:00+03:00"


def test_fixed_numeric_offset_round_trip():
    dt_utc = datetime(2024, 3, 1, 12, 0, 0, tzinfo=timezone.utc)
    server_naive = utc_dt_to_mt5_server_naive(dt_utc, 2)
    assert server_naive == datetime(2024, 3, 1, 14, 0, 0)
    mt5_fake = int(server_naive.replace(tzinfo=timezone.utc).timestamp())
    assert mt5_server_unix_to_utc_unix(mt5_fake, 2) == int(dt_utc.timestamp())


def test_msc_conversion_preserves_milliseconds():
    mt5_fake_sec = int(datetime(2024, 1, 15, 10, 0, 0, tzinfo=timezone.utc).timestamp())
    utc_msc = mt5_server_msc_to_utc_msc(mt5_fake_sec * 1000 + 345, "Europe/Helsinki")
    expected_sec = int(datetime(2024, 1, 15, 8, 0, 0, tzinfo=timezone.utc).timestamp())
    assert utc_msc == expected_sec * 1000 + 345


def test_parse_datetime_param_always_utc_aware():
    dt1 = parse_datetime_param("2024-05-01")
    dt2 = parse_datetime_param("2024-05-01T12:00:00+02:00")
    assert dt1.tzinfo == timezone.utc
    assert dt2.tzinfo == timezone.utc
    assert dt2.hour == 10


def test_invalid_timezone_raises():
    with pytest.raises(ValueError):
        format_utc_unix(1700000000, "Mars/Olympus")
