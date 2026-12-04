"""Data quality checks: deduplication, sorting, OHLC validation, gap detection, incomplete bar flagging."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Optional

import numpy as np
import pandas as pd

from server.models import QualityReport, TIMEFRAME_SECONDS, TimeframeEnum


def _is_weekend_gap(prev_utc: int, curr_utc: int) -> bool:
    """Return True if the gap between prev_utc and curr_utc spans a standard FX/CFD weekend.

    FX/CFD markets typically close Friday ~21:00-22:00 UTC and reopen Sunday ~21:00-22:00 UTC.
    """
    prev_dt = datetime.fromtimestamp(prev_utc, tz=timezone.utc)
    curr_dt = datetime.fromtimestamp(curr_utc, tz=timezone.utc)
    span_hours = (curr_utc - prev_utc) / 3600.0
    if span_hours > 72:
        return False
    # Check if Saturday (weekday == 5) lies between prev_dt and curr_dt
    return prev_dt.weekday() in (4, 5) and curr_dt.weekday() in (6, 0)


def clean_and_validate_rates(
    df: pd.DataFrame,
    timeframe: TimeframeEnum,
    now_utc: Optional[int] = None,
    compute_report: bool = True,
) -> tuple[pd.DataFrame, QualityReport]:
    """Deduplicate, sort ascending, validate OHLC, flag incomplete last bar, and detect gaps.

    Expects `df` to have columns:
    `time_unix`, `open`, `high`, `low`, `close`, `tick_volume`, `spread`, `real_volume`.
    """
    if now_utc is None:
        now_utc = int(datetime.now(timezone.utc).timestamp())

    if df.empty:
        return df.copy(), QualityReport(total_rows=0)

    work = df.copy()
    initial_rows = len(work)

    # 1. Sort ascending & drop duplicate timestamps (keep last/most recent update)
    work = work.sort_values("time_unix", ascending=True)
    work = work.drop_duplicates(subset=["time_unix"], keep="last").reset_index(drop=True)
    duplicates_dropped = initial_rows - len(work)

    # 2. Validate OHLC consistency: low <= min(open, close) and high >= max(open, close)
    max_oc = np.maximum(work["open"].to_numpy(), work["close"].to_numpy())
    min_oc = np.minimum(work["open"].to_numpy(), work["close"].to_numpy())
    highs = work["high"].to_numpy()
    lows = work["low"].to_numpy()

    bad_high = highs < max_oc
    bad_low = lows > min_oc
    ohlc_violations = int(np.sum(bad_high | bad_low))
    if ohlc_violations > 0:
        work["high"] = np.maximum(highs, max_oc)
        work["low"] = np.minimum(lows, min_oc)

    # 3. Flag incomplete forming bar
    tf_sec = TIMEFRAME_SECONDS[timeframe]
    bar_close_unix = work["time_unix"].to_numpy(dtype=np.int64) + tf_sec
    work["is_complete"] = bar_close_unix <= now_utc

    # 4. Gap detection
    expected_weekend_gaps = 0
    unexpected_gaps = 0
    gap_details: list[dict] = []

    if compute_report and len(work) > 1:
        times = work["time_unix"].to_numpy(dtype=np.int64)
        diffs = np.diff(times)
        # Allow minor tolerance for MN1 (28-31 days)
        threshold = tf_sec * 1.5 if timeframe != TimeframeEnum.MN1 else 32 * 86400
        gap_indices = np.where(diffs > threshold)[0]
        for idx in gap_indices:
            t_prev = int(times[idx])
            t_curr = int(times[idx + 1])
            is_wknd = _is_weekend_gap(t_prev, t_curr)
            if is_wknd:
                expected_weekend_gaps += 1
            else:
                unexpected_gaps += 1
                if len(gap_details) < 50:
                    gap_details.append(
                        {
                            "from_unix": t_prev,
                            "to_unix": t_curr,
                            "missing_seconds": t_curr - t_prev - tf_sec,
                            "from_utc": datetime.fromtimestamp(t_prev, tz=timezone.utc).isoformat(),
                            "to_utc": datetime.fromtimestamp(t_curr, tz=timezone.utc).isoformat(),
                        }
                    )

    report = QualityReport(
        total_rows=len(work),
        duplicates_dropped=duplicates_dropped,
        ohlc_violations_fixed=ohlc_violations,
        expected_weekend_gaps=expected_weekend_gaps,
        unexpected_gaps=unexpected_gaps,
        gap_details=gap_details,
    )
    return work, report
