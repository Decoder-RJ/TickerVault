# TickVault

**TickVault** is a production-grade, **read-only** MetaTrader 5 Historical Data API service that runs on a Windows VPS (where the MetaTrader 5 terminal is installed and logged in) and serves historical OHLCV bars, ticks, and symbol metadata over HTTPS to remote clients (macOS, Linux, Windows). It includes a thin, macOS-friendly Python client library (`mt5data_client`) with zero `MetaTrader5` dependency.

> **Legal & Terms Notice:** Redistributing broker market data to third parties may violate your broker's and/or MetaQuotes' Terms of Service. Deploy and use TickVault strictly for **personal or internal team research/trading only**.

---

## Architecture

- **Windows VPS (`server/`)**: FastAPI + Uvicorn (`--workers 1`), serializing all `MetaTrader5` calls through a single dedicated worker thread/queue (`MT5Worker`) with exponential-backoff auto-reconnect.
- **Data Layer**: Per-`(symbol, timeframe)` Parquet cache on disk, background incremental sync + startup chunked backfill (`SyncManager`), in-memory LRU + `ETag` caching, OHLC validation, weekend vs. real gap reporting, and incomplete forming-bar flagging (`is_complete=false`).
- **macOS / Remote Client (`client/mt5data_client`)**: Pure Python (`httpx`, `pandas`, `pyarrow`). Supports Parquet binary transfer (with JSON fallback), automatic date-range chunking, cursor pagination for ticks, optional local disk cache, and the `mt5data` CLI.
- **Local Development / CI (`MT5_BACKEND=mock`)**: Deterministic synthetic MT5 backend so the full stack and test suite run natively on macOS/Linux.

---

## Quick Start (Windows VPS)

1. Unzip `TickVault-vps.zip` to `C:\TickVault` on your Windows VPS.
2. Ensure MetaTrader 5 terminal is open and logged in (or set `MT5_LOGIN`, `MT5_PASSWORD`, `MT5_SERVER` in `.env`).
3. Review `config.yaml` (especially `mt5.server_timezone`, e.g. `"Europe/Helsinki"` or fixed offset `2`).
4. **Option A — One-Click Run**: Double-click `run_vps.bat` (creates `.venv`, installs dependencies, and starts Uvicorn on `127.0.0.1:8000`).
5. **Option B — Windows Service (Auto-Start at Boot)**: Run PowerShell as Administrator:
   ```powershell
   cd C:\TickVault
   .\deploy\install_vps.ps1
   ```
   Then start Caddy (`deploy\Caddyfile`) or Cloudflare Tunnel in front of `127.0.0.1:8000` for HTTPS (see `deploy\nssm_instructions.md`).

### Personal Secret Access Code (Authentication)
- Your `.env` file includes `BOOTSTRAP_API_KEY`, which is automatically registered (hashed with `API_KEY_PEPPER`) on server startup so only you can access TickVault.
- Every data request **must** include your code in either header:
  - `X-API-Key: <YOUR_CODE>`
  - `Authorization: Bearer <YOUR_CODE>`
- Repeated invalid codes from an IP trigger an automatic fail2ban lockout.
- To create additional keys or revoke a key later:
  ```powershell
  .\.venv\Scripts\python.exe -m server.auth create --name macbook --rate-limit 120
  .\.venv\Scripts\python.exe -m server.auth revoke --name macbook
  .\.venv\Scripts\python.exe -m server.auth list
  ```

---

## macOS Client Installation & Usage

Install on your Mac (Apple Silicon or Intel, Python 3.10+):
```bash
pip install ./mt5-data-api/client
```

### Python Library
```python
from mt5data_client import MT5Data

api = MT5Data(
    base_url="https://data.yourdomain.com",
    api_key="YOUR_SECRET_CODE",
    cache_dir="~/.cache/tickvault",
)

# Check health
print(api.health())

# Fetch OHLCV bars (returns pandas DataFrame with UTC DatetimeIndex)
df = api.rates("EURUSD", "H1", start="2020-01-01", end="2024-01-01")

# Multi-symbol aligned close matrix
closes = api.multi(["EURUSD", "GBPUSD", "XAUUSD"], "D1", start="2022-01-01")

# Tick data (auto-paginated)
ticks = api.ticks("XAUUSD", start="2024-05-01T00:00:00Z", end="2024-05-01T02:00:00Z")

# Latest bars (includes forming bar with is_complete=False)
latest = api.latest("EURUSD", "M1", count=100)
```

### CLI
```bash
export MT5DATA_URL="https://data.yourdomain.com"
export MT5DATA_API_KEY="YOUR_SECRET_CODE"

mt5data health
mt5data symbols --group "*USD*"
mt5data rates EURUSD H1 --start 2020-01-01 --out eurusd_h1.parquet
```

### `curl` Example
```bash
curl -H "X-API-Key: YOUR_SECRET_CODE" \
  "https://data.yourdomain.com/rates?symbol=XAUUSD&timeframe=H1&count=1000"
```

---

## API Endpoints

| Method | Path | Description |
|---|---|---|
| `GET` | `/health` | Terminal connection status, account server, last tick time, uptime, version |
| `GET` | `/symbols` | List symbols (`group`, `only_visible`) with digits, point, spread, swaps, contract size |
| `GET` | `/symbol/{symbol}` | Full `symbol_info` metadata |
| `GET` | `/rates` | Historical OHLCV bars by `start`/`end` or `count` (`json`, `csv`, `parquet`) |
| `GET` | `/latest` | Most recent bars with forming bar flagged `is_complete=false` |
| `GET` | `/ticks` | Cursor-paginated tick data (`ALL`, `INFO`, `TRADE`) |
| `GET` | `/rates/multi` | Aligned multi-symbol close matrix (wide format) |
| `POST` | `/rates/batch` | Multiple `(symbol, timeframe)` queries in one call |
| `GET` | `/metrics` | Prometheus metrics |

---

## Timezone Verification Against MT5 Terminal

MT5's Python API returns bar timestamps as integers representing **broker server wall-clock time** encoded as UTC.
`server/timeutil.py` converts these timestamps using `mt5.server_timezone` (e.g., `Europe/Helsinki` for EET/EEST brokers, or a fixed offset like `2` / `3`) into true UTC before caching or returning data.

To verify against your MT5 chart:
1. Pick a known H1 bar on your MT5 terminal chart (e.g., `2024.01.15 10:00` broker time).
2. Query `/rates?symbol=EURUSD&timeframe=H1&start=2024-01-15T00:00:00Z&end=2024-01-15T23:00:00Z&tz=UTC`.
3. Confirm the returned `time` matches `10:00 - broker_offset` (e.g., `2024-01-15T08:00:00+00:00` for UTC+2).
4. Query with `&tz=Europe/Helsinki` and confirm it matches `2024-01-15T10:00:00+02:00`.

---

## Running Locally on macOS (Mock Backend & Tests)

```bash
pip install -r requirements.txt
pip install -e ./client
MT5_BACKEND=mock pytest -v
```

To run the integration test against a live Windows VPS:
```bash
MT5DATA_URL="https://data.yourdomain.com" MT5DATA_API_KEY="YOUR_SECRET_CODE" python tests/integration_test.py
```

---

## Security Checklist

- [ ] **HTTPS Only**: Terminate TLS with Caddy (`deploy/Caddyfile`) or Cloudflare Tunnel; never expose Uvicorn directly to the internet.
- [ ] **Bind Localhost**: Keep `server.host: "127.0.0.1"` and `server.workers: 1` in `config.yaml`.
- [ ] **Firewall**: Block port `8000` externally; only allow `80/443` (or zero inbound ports with Cloudflare Tunnel).
- [ ] **Strong Pepper & Secret Code**: Keep `API_KEY_PEPPER` and `BOOTSTRAP_API_KEY` private in `.env`.
- [ ] **Least Privilege**: Create separate named API keys per device (`python -m server.auth create --name ...`) and revoke unused keys immediately.
- [ ] **IP Allowlist**: Populate `server.ip_allowlist` in `config.yaml` if your clients have static IPs or VPN IPs.
- [ ] **No Secrets in Git**: Ensure `.env`, `data/api_keys.db`, and `logs/` are never committed.
- [ ] **Read-Only**: Service exposes zero order-execution or account-balance/login endpoints.
