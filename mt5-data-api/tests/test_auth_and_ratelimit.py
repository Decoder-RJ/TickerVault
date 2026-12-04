"""Tests for API key hashing, revocation, per-key rate limiting, fail2ban, and IP allowlist."""

import sqlite3

from server.auth import is_ip_allowed


def test_keys_stored_hashed_and_revocation_works(test_app_env):
    app, client, raw_key, cfg = test_app_env

    # Raw key must NOT appear in SQLite
    conn = sqlite3.connect(cfg.security.key_db_path)
    rows = conn.execute("SELECT key_hash, key_prefix FROM api_keys").fetchall()
    conn.close()
    assert len(rows) == 1
    assert rows[0][0] != raw_key
    assert len(rows[0][0]) == 64  # SHA-256 hex

    # Valid key succeeds via X-API-Key and Authorization: Bearer
    r = client.get("/symbols", headers={"X-API-Key": raw_key})
    assert r.status_code == 200
    r_bearer = client.get("/symbols", headers={"Authorization": f"Bearer {raw_key}"})
    assert r_bearer.status_code == 200

    # Revoke key -> 401
    assert app.state.ctx.key_store.set_enabled("test-client", False)
    r = client.get("/symbols", headers={"X-API-Key": raw_key})
    assert r.status_code == 401

    # Re-enable -> 200
    assert app.state.ctx.key_store.set_enabled("test-client", True)
    r = client.get("/symbols", headers={"X-API-Key": raw_key})
    assert r.status_code == 200


def test_per_key_rate_limit(test_app_env):
    app, client, _, _ = test_app_env
    tight_key = "mt5d_tight_rate_limit_key_123456"
    app.state.ctx.key_store.register_known_key("tight", tight_key, rate_limit_per_min=3)

    for _ in range(3):
        r = client.get("/symbols", headers={"X-API-Key": tight_key})
        assert r.status_code == 200

    r4 = client.get("/symbols", headers={"X-API-Key": tight_key})
    assert r4.status_code == 429
    assert "Retry-After" in r4.headers


def test_fail2ban_locks_out_repeated_bad_keys(test_app_env):
    _, client, raw_key, cfg = test_app_env
    headers_ip = {"X-Forwarded-For": "198.51.100.77"}

    for _ in range(cfg.security.fail2ban_max_attempts):
        r = client.get("/symbols", headers={**headers_ip, "X-API-Key": "wrong-key"})
        assert r.status_code == 401

    # Next request from same IP (even with valid key!) is banned with 403
    r_banned = client.get("/symbols", headers={**headers_ip, "X-API-Key": raw_key})
    assert r_banned.status_code == 403
    assert "Retry-After" in r_banned.headers


def test_ip_allowlist_matching():
    allowlist = ["203.0.113.5", "10.0.0.0/8"]
    assert is_ip_allowed("203.0.113.5", allowlist) is True
    assert is_ip_allowed("10.24.1.9", allowlist) is True
    assert is_ip_allowed("192.0.2.1", allowlist) is False
    assert is_ip_allowed("192.0.2.1", []) is True
