# TickVault — Mac / IDE Client Guide

Use **TickVault** (`mt5data_client`) from any Python project, Jupyter notebook, or IDE on your Mac (Apple Silicon or Intel, Python 3.10+) to fetch historical OHLCV bars, ticks, and symbol metadata from your Windows VPS over HTTPS — **no MetaTrader 5 installation required on Mac**.

---

## 1. Install the Client Library

From your Mac terminal (or your IDE's virtual environment):

```bash
pip install "/Users/rajvitmal/Desktop/untitled folder/window to mac mt5/mt5-data-api/client"
```

---

## 2. Quick Start in Python

```python
from mt5data_client import MT5Data

api = MT5Data(
    base_url="https://rational-plaza-caribbean-oak.trycloudflare.com",  # your VPS HTTPS URL
    api_key="YOUR_SECRET_API_KEY",                                      # your secret code
    cache_dir="~/.cache/tickvault",                                      # optional local disk cache
)

# 1. Check server & MT5 terminal health
print(api.health())

# 2. Fetch historical OHLCV bars (returns pandas DataFrame with UTC DatetimeIndex)
df = api.rates("EURUSD", "H1", start="2024-01-01", end="2024-06-01")
print(df.tail())

# Or fetch the last N bars
df_recent = api.rates("XAUUSD", "M15", count=1000)

# 3. Multi-symbol aligned close matrix (wide DataFrame for quant research)
closes = api.multi(["EURUSD", "GBPUSD", "XAUUSD"], "D1", start="2022-01-01")

# 4. Tick data (automatically paginated)
ticks = api.ticks("XAUUSD", start="2024-05-01T00:00:00Z", end="2024-05-01T02:00:00Z")

# 5. Latest bars (forming bar is flagged with is_complete=False)
latest = api.latest("EURUSD", "M1", count=100)

# 6. Batch multiple symbols/timeframes in one HTTP call
batch = api.batch([
    {"symbol": "EURUSD", "timeframe": "H1", "count": 500},
    {"symbol": "XAUUSD", "timeframe": "D1", "count": 200},
])

# 7. List available symbols or inspect one symbol
usd_symbols = api.symbols(group="*USD*", only_visible=True)
xau_info = api.symbol("XAUUSD")
```

> **Tip:** You can also use `with MT5Data(...) as api:` so the HTTP connection closes cleanly when done.

---

## 3. Supported Timeframes & Timezones

- **Timeframes:** `M1`, `M5`, `M15`, `M30`, `H1`, `H4`, `D1`, `W1`, `MN1`
- **Timestamps:** All DataFrames use a **UTC-aware `DatetimeIndex`** by default. Pass `tz="America/New_York"` (or any IANA timezone) if you want another timezone.

---

## 4. CLI Usage (`mt5data`)

Set your environment variables once in your shell or `.env`:
```bash
export MT5DATA_URL="https://rational-plaza-caribbean-oak.trycloudflare.com"
export MT5DATA_API_KEY="YOUR_SECRET_API_KEY"
```

Then run commands from anywhere:
```bash
mt5data health
mt5data symbols --group "*USD*"
mt5data rates EURUSD H1 --start 2024-01-01 --out eurusd_h1.parquet
mt5data latest XAUUSD M1 --count 50
mt5data ticks EURUSD --start 2024-05-01T00:00:00Z --end 2024-05-01T01:00:00Z --out ticks.parquet
```

---

## 5. Error Handling

```python
from mt5data_client import (
    MT5Data,
    AuthError,
    RateLimitError,
    SymbolNotFound,
    ServerUnavailable,
)

try:
    df = api.rates("EURUSD", "H1", count=100)
except AuthError:
    print("Invalid or missing API key.")
except RateLimitError as e:
    print(f"Rate limit hit. Retry after {e.retry_after}s.")
except SymbolNotFound:
    print("Symbol not found on MT5 terminal.")
except ServerUnavailable:
    print("VPS or MT5 terminal is currently unreachable.")
```
