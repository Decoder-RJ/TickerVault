"""Command-line interface for mt5data_client (`mt5data`)."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Optional

from mt5data_client.client import MT5Data


def _save_df(df, out_path: str) -> None:
    p = Path(out_path)
    p.parent.mkdir(parents=True, exist_ok=True)
    if p.suffix.lower() == ".csv":
        df.to_csv(p, index=True)
    elif p.suffix.lower() == ".json":
        df.to_json(p, orient="records", date_format="iso")
    else:
        df.to_parquet(p, index=True, compression="snappy")
    print(f"Saved {len(df)} rows to {p}")


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="mt5data", description="MT5 Historical Data CLI")
    parser.add_argument(
        "--url",
        default=os.getenv("MT5DATA_URL", "http://127.0.0.1:8000"),
        help="API base URL (or set MT5DATA_URL)",
    )
    parser.add_argument(
        "--api-key",
        default=os.getenv("MT5DATA_API_KEY", ""),
        help="API key (or set MT5DATA_API_KEY)",
    )
    parser.add_argument("--cache-dir", default=None, help="Optional local cache directory")

    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("health", help="Check server and MT5 terminal health")

    p_sym = sub.add_parser("symbols", help="List available symbols")
    p_sym.add_argument("--group", default=None)
    p_sym.add_argument("--visible", action="store_true")

    p_rates = sub.add_parser("rates", help="Download historical OHLCV bars")
    p_rates.add_argument("symbol")
    p_rates.add_argument("timeframe", default="H1")
    p_rates.add_argument("--start", default=None)
    p_rates.add_argument("--end", default=None)
    p_rates.add_argument("--count", type=int, default=None)
    p_rates.add_argument("--tz", default="UTC")
    p_rates.add_argument("--out", default=None, help="Output file (.parquet, .csv, .json)")

    p_latest = sub.add_parser("latest", help="Fetch latest bars")
    p_latest.add_argument("symbol")
    p_latest.add_argument("timeframe", default="M1")
    p_latest.add_argument("--count", type=int, default=100)
    p_latest.add_argument("--out", default=None)

    p_ticks = sub.add_parser("ticks", help="Download tick data")
    p_ticks.add_argument("symbol")
    p_ticks.add_argument("--start", required=True)
    p_ticks.add_argument("--end", default=None)
    p_ticks.add_argument("--flags", default="ALL", choices=["ALL", "INFO", "TRADE"])
    p_ticks.add_argument("--out", default=None)

    args = parser.parse_args(argv)

    with MT5Data(base_url=args.url, api_key=args.api_key, cache_dir=args.cache_dir) as api:
        if args.cmd == "health":
            print(json.dumps(api.health(), indent=2))
            return 0

        if args.cmd == "symbols":
            syms = api.symbols(group=args.group, only_visible=args.visible)
            for s in syms:
                print(f"{s['name']:<12} digits={s['digits']} spread={s['spread']} {s['description']}")
            return 0

        if args.cmd == "rates":
            df = api.rates(
                args.symbol,
                args.timeframe,
                start=args.start,
                end=args.end,
                count=args.count,
                tz=args.tz,
            )
            if args.out:
                _save_df(df, args.out)
            else:
                print(df.tail(20).to_string())
            return 0

        if args.cmd == "latest":
            df = api.latest(args.symbol, args.timeframe, count=args.count)
            if args.out:
                _save_df(df, args.out)
            else:
                print(df.to_string())
            return 0

        if args.cmd == "ticks":
            df = api.ticks(args.symbol, start=args.start, end=args.end, flags=args.flags)
            if args.out:
                _save_df(df, args.out)
            else:
                print(df.tail(20).to_string())
            return 0

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
