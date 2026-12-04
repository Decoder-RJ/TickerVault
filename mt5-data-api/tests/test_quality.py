"""Tests for data quality checks: dedup, sorting, OHLC repair, gap detection, incomplete bar."""

from datetime import datetime, timezone

import pandas as pd

from server.models import TimeframeEnum
from server.quality import clean_and_validate_rates


def test_dedup_sort_and_ohlc_repair():
    t0 = int(datetime(2024, 1, 15, 10, 0, tzinfo=timezone.utc).timestamp())
    t1 = t0 + 3600
    t2 = t1 + 3600

    df = pd.DataFrame(
        [
            # Out of order + duplicate t1 + OHLC violation on t2
            {"time_unix": t1, "open": 1.10, "high": 1.12, "low": 1.09, "close": 1.11, "tick_volume": 100, "spread": 5, "real_volume": 1000},
            {"time_unix": t0, "open": 1.09, "high": 1.11, "low": 1.08, "close": 1.10, "tick_volume": 90, "spread": 5, "real_volume": 900},
            {"time_unix": t1, "open": 1.10, "high": 1.12, "low": 1.09, "close": 1.115, "tick_volume": 105, "spread": 5, "real_volume": 1050},
            {"time_unix": t2, "open": 1.11, "high": 1.10, "low": 1.12, "close": 1.115, "tick_volume": 80, "spread": 5, "real_volume": 800},
        ]
    )

    cleaned, report = clean_and_validate_rates(
        df, TimeframeEnum.H1, now_utc=t2 + 1800, compute_report=True
    )
    assert len(cleaned) == 3
    assert report.duplicates_dropped == 1
    assert report.ohlc_violations_fixed == 1
    # Sorted ascending
    assert list(cleaned["time_unix"]) == [t0, t1, t2]
    # Kept latest duplicate
    assert cleaned.loc[1, "close"] == 1.115
    # Repaired high/low on t2
    assert cleaned.loc[2, "high"] >= max(cleaned.loc[2, "open"], cleaned.loc[2, "close"])
    assert cleaned.loc[2, "low"] <= min(cleaned.loc[2, "open"], cleaned.loc[2, "close"])
    # Incomplete forming bar flagged
    assert bool(cleaned.loc[0, "is_complete"]) is True
    assert bool(cleaned.loc[1, "is_complete"]) is True
    assert bool(cleaned.loc[2, "is_complete"]) is False


def test_weekend_vs_unexpected_gaps():
    # Friday 2024-01-12 21:00 UTC -> Sunday 2024-01-14 22:00 UTC (weekend gap)
    fri = int(datetime(2024, 1, 12, 21, 0, tzinfo=timezone.utc).timestamp())
    sun = int(datetime(2024, 1, 14, 22, 0, tzinfo=timezone.utc).timestamp())
    # Plus an unexpected 5-hour gap on Monday
    mon_a = int(datetime(2024, 1, 15, 10, 0, tzinfo=timezone.utc).timestamp())
    mon_b = int(datetime(2024, 1, 15, 15, 0, tzinfo=timezone.utc).timestamp())

    df = pd.DataFrame(
        [
            {"time_unix": fri, "open": 1.1, "high": 1.1, "low": 1.1, "close": 1.1, "tick_volume": 1, "spread": 1, "real_volume": 1},
            {"time_unix": sun, "open": 1.1, "high": 1.1, "low": 1.1, "close": 1.1, "tick_volume": 1, "spread": 1, "real_volume": 1},
            {"time_unix": mon_a, "open": 1.1, "high": 1.1, "low": 1.1, "close": 1.1, "tick_volume": 1, "spread": 1, "real_volume": 1},
            {"time_unix": mon_b, "open": 1.1, "high": 1.1, "low": 1.1, "close": 1.1, "tick_volume": 1, "spread": 1, "real_volume": 1},
        ]
    )

    _, report = clean_and_validate_rates(df, TimeframeEnum.H1, now_utc=mon_b + 7200)
    assert report.expected_weekend_gaps == 1
    assert report.unexpected_gaps == 2  # sun->mon_a and mon_a->mon_b
