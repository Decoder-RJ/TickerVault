"""Integration test script to verify a live Windows VPS deployment from macOS.

Usage:
    MT5DATA_URL="https://data.yourdomain.com" MT5DATA_API_KEY="mt5d_..." python tests/integration_test.py
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "client"))

from mt5data_client import MT5Data  # noqa: E402


def main() -> int:
    url = os.getenv("MT5DATA_URL")
    key = os.getenv("MT5DATA_API_KEY")
    if not url or not key:
        print("Set MT5DATA_URL and MT5DATA_API_KEY environment variables.", file=sys.stderr)
        return 1

    with MT5Data(base_url=url, api_key=key) as api:
        health = api.health()
        print("Health:", health)
        assert health["terminal_connected"] is True

        df = api.rates("EURUSD", "H1", count=100)
        print(f"EURUSD H1 count={len(df)} range={df.index.min()} -> {df.index.max()}")
        assert len(df) == 100

        multi = api.multi(["EURUSD", "GBPUSD", "XAUUSD"], "D1", start="2024-01-01")
        print(f"Multi shape={multi.shape}")
        assert not multi.empty

        latest = api.latest("EURUSD", "M1", count=10)
        print(f"Latest M1 last is_complete={latest['is_complete'].iloc[-1]}")

    print("Integration test PASSED.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
