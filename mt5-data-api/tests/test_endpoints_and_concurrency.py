"""Tests for all API endpoints, formats, pagination, ETag, and 20-thread concurrency."""

import concurrent.futures
import io

import pandas as pd


def test_health_and_symbols(test_app_env):
    _, client, raw_key, _ = test_app_env
    h = client.get("/health")
    assert h.status_code == 200
    body = h.json()
    assert body["terminal_connected"] is True
    assert body["backend"] == "mock"
    assert "password" not in body
    assert "login" not in body

    s = client.get("/symbols?group=*USD*&only_visible=true", headers={"X-API-Key": raw_key})
    assert s.status_code == 200
    names = {item["name"] for item in s.json()}
    assert {"EURUSD", "GBPUSD", "USDJPY", "XAUUSD"}.issubset(names)
    assert "AUDUSD" not in names  # AUDUSD is visible=False in mock

    info = client.get("/symbol/XAUUSD", headers={"X-API-Key": raw_key})
    assert info.status_code == 200
    assert info.json()["digits"] == 2


def test_rates_json_csv_parquet_and_etag(test_app_env):
    _, client, raw_key, _ = test_app_env
    headers = {"X-API-Key": raw_key}

    r_json = client.get(
        "/rates?symbol=EURUSD&timeframe=H1&start=2024-01-02&end=2024-01-05&include_quality=true",
        headers=headers,
    )
    assert r_json.status_code == 200
    data = r_json.json()
    assert data["count"] > 0
    assert data["timezone"] == "UTC"
    assert data["data"][0]["time"].endswith("+00:00")
    etag = r_json.headers.get("ETag")
    assert etag

    # ETag 304 Not Modified
    r_304 = client.get(
        "/rates?symbol=EURUSD&timeframe=H1&start=2024-01-02&end=2024-01-05&include_quality=true",
        headers={**headers, "If-None-Match": etag},
    )
    assert r_304.status_code == 304

    # CSV
    r_csv = client.get(
        "/rates?symbol=EURUSD&timeframe=H1&count=25&format=csv",
        headers=headers,
    )
    assert r_csv.status_code == 200
    df_csv = pd.read_csv(io.StringIO(r_csv.text))
    assert len(df_csv) == 25

    # Parquet
    r_pq = client.get(
        "/rates?symbol=EURUSD&timeframe=H1&count=25&format=parquet",
        headers=headers,
    )
    assert r_pq.status_code == 200
    df_pq = pd.read_parquet(io.BytesIO(r_pq.content))
    assert len(df_pq) == 25


def test_latest_flags_incomplete_forming_bar(test_app_env):
    _, client, raw_key, _ = test_app_env
    r = client.get("/latest?symbol=EURUSD&timeframe=H1&count=10", headers={"X-API-Key": raw_key})
    assert r.status_code == 200
    bars = r.json()["data"]
    assert len(bars) == 10
    assert bars[-1]["is_complete"] is False
    assert bars[0]["is_complete"] is True


def test_ticks_pagination_and_cap(test_app_env):
    _, client, raw_key, _ = test_app_env
    headers = {"X-API-Key": raw_key}

    p1 = client.get(
        "/ticks?symbol=XAUUSD&start=2024-05-01T00:00:00Z&end=2024-05-01T01:00:00Z&limit=50",
        headers=headers,
    )
    assert p1.status_code == 200
    j1 = p1.json()
    assert j1["count"] == 50
    assert j1["has_more"] is True
    assert j1["next_cursor"] is not None

    p2 = client.get(
        f"/ticks?symbol=XAUUSD&start=2024-05-01T00:00:00Z&end=2024-05-01T01:00:00Z&limit=50&cursor={j1['next_cursor']}",
        headers=headers,
    )
    assert p2.status_code == 200
    j2 = p2.json()
    assert j2["count"] > 0
    assert j2["data"][0]["time_msc"] > j1["data"][-1]["time_msc"]


def test_multi_and_batch_and_metrics(test_app_env):
    _, client, raw_key, _ = test_app_env
    headers = {"X-API-Key": raw_key}

    m = client.get(
        "/rates/multi?symbols=EURUSD,GBPUSD,XAUUSD&timeframe=D1&start=2024-01-01&end=2024-01-20",
        headers=headers,
    )
    assert m.status_code == 200
    mj = m.json()
    assert mj["count"] > 0
    assert "EURUSD" in mj["data"][0]
    assert "XAUUSD" in mj["data"][0]

    b = client.post(
        "/rates/batch",
        headers=headers,
        json={
            "items": [
                {"symbol": "EURUSD", "timeframe": "H1", "count": 10},
                {"symbol": "XAUUSD", "timeframe": "D1", "count": 5},
            ]
        },
    )
    assert b.status_code == 200
    assert len(b.json()["results"]) == 2

    met = client.get("/metrics", headers=headers)
    assert met.status_code == 200
    assert "mt5data_terminal_connected 1" in met.text


def test_20_concurrent_clients_never_crash_or_deadlock(test_app_env):
    _, client, raw_key, _ = test_app_env
    symbols = ["EURUSD", "GBPUSD", "USDJPY", "XAUUSD", "AUDUSD"]

    def _worker_req(idx: int):
        sym = symbols[idx % len(symbols)]
        r = client.get(
            f"/rates?symbol={sym}&timeframe=H1&count=100",
            headers={"X-API-Key": raw_key},
        )
        return r.status_code, r.json()["symbol"], r.json()["count"]

    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as pool:
        results = list(pool.map(_worker_req, range(20)))

    assert len(results) == 20
    for status_code, sym, cnt in results:
        assert status_code == 200
        assert sym in symbols
        assert cnt == 100
