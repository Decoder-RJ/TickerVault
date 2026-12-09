# TickVault

**TickVault** is a production-grade, **read-only** MetaTrader 5 Historical Data API service that runs on a Windows VPS (alongside the MetaTrader 5 terminal) and serves historical OHLCV bars, ticks, and symbol metadata over HTTPS to remote clients (macOS, Linux, Windows). It includes a thin, macOS-friendly Python client (`mt5data_client`) with zero `MetaTrader5` dependency.

> **Legal & Terms Notice:** Redistributing broker market data to third parties may violate your broker's and/or MetaQuotes' Terms of Service. Deploy and use TickVault strictly for **personal or internal team research/trading only**.

---

## Repository Structure

```text
.
├── mt5-data-api/          # Windows VPS FastAPI server, macOS client package, tests & deploy scripts
│   ├── server/            # Single-threaded MT5 gateway, Parquet cache, sync job, auth & quality checks
│   ├── client/            # Pure-Python pip-installable client (`mt5data_client`) & `mt5data` CLI
│   ├── deploy/            # PowerShell VPS setup, NSSM instructions, Caddyfile
│   ├── tests/             # Unit/concurrency tests (MockMT5) + live VPS integration test
│   └── README.md          # Full server & deployment documentation
└── CLIENT_README.md       # Quick-start guide for macOS / IDE client usage
```

---

## Quick Start

### 1. Windows VPS (Server)
See [mt5-data-api/README.md](mt5-data-api/README.md) for full setup, NSSM Windows Service, and Caddy / Cloudflare Tunnel HTTPS instructions.

```powershell
cd mt5-data-api
.\run_vps.bat
```

### 2. macOS / Linux (Client)
See [CLIENT_README.md](CLIENT_README.md) for full Python and CLI examples.

```bash
pip install ./mt5-data-api/client
```

```python
from mt5data_client import MT5Data

api = MT5Data(
    base_url="https://your-tickvault-url",
    api_key="YOUR_SECRET_API_KEY",
    cache_dir="~/.cache/tickvault",
)

df = api.rates("XAUUSD", "H1", start="2024-01-01", end="2024-12-01")
closes = api.multi(["EURUSD", "GBPUSD", "XAUUSD"], "D1", start="2022-01-01")
```

---

## Key Features & Endpoints

- **Thread-safe MT5 Gateway:** Serializes all `MetaTrader5` calls through a single worker thread/queue with exponential-backoff auto-reconnect and a `MockMT5` backend (`MT5_BACKEND=mock`) for macOS/CI testing.
- **Caching & Data Quality:** On-disk Parquet cache, background incremental sync, startup backfill, in-memory LRU + `ETag` caching, OHLC validation, weekend vs. unexpected gap reporting, and incomplete forming-bar flagging (`is_complete=false`).
- **Timezones:** Converts MT5 broker server time to UTC-aware timestamps by default (or any IANA `tz` query parameter).
- **Security:** Hashed `X-API-Key` / `Authorization: Bearer` auth in SQLite, per-key sliding-window rate limits, fail2ban IP lockout, optional IP allowlist, and zero order/account-balance endpoints.
- **Endpoints:** `GET /health`, `GET /symbols`, `GET /symbol/{symbol}`, `GET /rates`, `GET /latest`, `GET /ticks`, `GET /rates/multi`, `POST /rates/batch`, `GET /metrics`.

---

## Running Tests (macOS / Linux)

```bash
cd mt5-data-api
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
pip install -e ./client
MT5_BACKEND=mock pytest -v
```
