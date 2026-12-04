"""API key SQLite store (hashed keys), CLI management, rate limiter, IP allowlist, and fail2ban."""

from __future__ import annotations

import argparse
import hashlib
import hmac
import ipaddress
import secrets
import sqlite3
import sys
import threading
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from fastapi import HTTPException, Request, status

from server.config import SecuritySettings, get_config


@dataclass
class APIKeyRecord:
    name: str
    key_prefix: str
    rate_limit_per_min: int
    enabled: bool


def hash_api_key(raw_key: str, pepper: str) -> str:
    """Compute keyed HMAC-SHA256 hash of an API key."""
    return hmac.new(
        pepper.encode("utf-8"),
        raw_key.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


class APIKeyStore:
    """SQLite-backed API key store storing only hashed keys."""

    def __init__(self, db_path: str, pepper: str, default_rate_limit: int = 120) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.pepper = pepper
        self.default_rate_limit = default_rate_limit
        self._lock = threading.Lock()
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS api_keys (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT UNIQUE NOT NULL,
                    key_hash TEXT UNIQUE NOT NULL,
                    key_prefix TEXT NOT NULL,
                    rate_limit_per_min INTEGER NOT NULL,
                    enabled INTEGER NOT NULL DEFAULT 1,
                    created_at TEXT NOT NULL,
                    last_used_at TEXT
                )
                """
            )
            conn.commit()

    def create_key(self, name: str, rate_limit_per_min: Optional[int] = None) -> str:
        """Create a new API key and return the plaintext key ONCE."""
        raw_key = f"mt5d_{secrets.token_urlsafe(32)}"
        key_hash = hash_api_key(raw_key, self.pepper)
        prefix = raw_key[:12]
        rl = rate_limit_per_min if rate_limit_per_min is not None else self.default_rate_limit
        now = datetime.now(timezone.utc).isoformat()
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT INTO api_keys (name, key_hash, key_prefix, rate_limit_per_min, enabled, created_at)
                VALUES (?, ?, ?, ?, 1, ?)
                """,
                (name, key_hash, prefix, rl, now),
            )
            conn.commit()
        return raw_key

    def register_known_key(
        self, name: str, raw_key: str, rate_limit_per_min: Optional[int] = None
    ) -> None:
        """Upsert a specific key (primarily for tests/bootstrapping)."""
        key_hash = hash_api_key(raw_key, self.pepper)
        prefix = raw_key[:12]
        rl = rate_limit_per_min if rate_limit_per_min is not None else self.default_rate_limit
        now = datetime.now(timezone.utc).isoformat()
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT INTO api_keys (name, key_hash, key_prefix, rate_limit_per_min, enabled, created_at)
                VALUES (?, ?, ?, ?, 1, ?)
                ON CONFLICT(name) DO UPDATE SET
                    key_hash=excluded.key_hash,
                    key_prefix=excluded.key_prefix,
                    rate_limit_per_min=excluded.rate_limit_per_min,
                    enabled=1
                """,
                (name, key_hash, prefix, rl, now),
            )
            conn.commit()

    def set_enabled(self, name: str, enabled: bool) -> bool:
        with self._lock, self._connect() as conn:
            cur = conn.execute(
                "UPDATE api_keys SET enabled = ? WHERE name = ?",
                (1 if enabled else 0, name),
            )
            conn.commit()
            return cur.rowcount > 0

    def list_keys(self) -> list[dict]:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "SELECT id, name, key_prefix, rate_limit_per_min, enabled, created_at, last_used_at FROM api_keys ORDER BY id"
            ).fetchall()
            return [dict(r) for r in rows]

    def verify_key(self, raw_key: str) -> Optional[APIKeyRecord]:
        if not raw_key:
            return None
        key_hash = hash_api_key(raw_key, self.pepper)
        now = datetime.now(timezone.utc).isoformat()
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT name, key_prefix, rate_limit_per_min, enabled FROM api_keys WHERE key_hash = ?",
                (key_hash,),
            ).fetchone()
            if row is None or not bool(row["enabled"]):
                return None
            conn.execute("UPDATE api_keys SET last_used_at = ? WHERE key_hash = ?", (now, key_hash))
            conn.commit()
            return APIKeyRecord(
                name=row["name"],
                key_prefix=row["key_prefix"],
                rate_limit_per_min=int(row["rate_limit_per_min"]),
                enabled=bool(row["enabled"]),
            )


class SlidingWindowRateLimiter:
    """Thread-safe per-key sliding-window rate limiter (requests per 60s)."""

    def __init__(self) -> None:
        self._hits: dict[str, deque[float]] = {}
        self._lock = threading.Lock()

    def check_and_record(self, key_name: str, limit_per_min: int) -> tuple[bool, int]:
        """Return (allowed, retry_after_sec)."""
        if limit_per_min <= 0:
            return True, 0
        now = time.monotonic()
        cutoff = now - 60.0
        with self._lock:
            dq = self._hits.setdefault(key_name, deque())
            while dq and dq[0] <= cutoff:
                dq.popleft()
            if len(dq) >= limit_per_min:
                retry_after = max(1, int(60.0 - (now - dq[0])) + 1)
                return False, retry_after
            dq.append(now)
            return True, 0


class Fail2BanTracker:
    """Tracks repeated invalid API key attempts per IP and temporarily bans offenders."""

    def __init__(self, max_attempts: int = 10, window_sec: int = 300, ban_sec: int = 900) -> None:
        self.max_attempts = max_attempts
        self.window_sec = window_sec
        self.ban_sec = ban_sec
        self._failures: dict[str, deque[float]] = {}
        self._banned_until: dict[str, float] = {}
        self._lock = threading.Lock()

    def is_banned(self, ip: str) -> tuple[bool, int]:
        now = time.monotonic()
        with self._lock:
            until = self._banned_until.get(ip)
            if until is None:
                return False, 0
            if now >= until:
                del self._banned_until[ip]
                return False, 0
            return True, max(1, int(until - now))

    def record_failure(self, ip: str) -> bool:
        """Record a failed auth attempt; returns True if IP is now banned."""
        now = time.monotonic()
        cutoff = now - self.window_sec
        with self._lock:
            dq = self._failures.setdefault(ip, deque())
            while dq and dq[0] <= cutoff:
                dq.popleft()
            dq.append(now)
            if len(dq) >= self.max_attempts:
                self._banned_until[ip] = now + self.ban_sec
                dq.clear()
                return True
            return False

    def clear_ip(self, ip: str) -> None:
        with self._lock:
            self._failures.pop(ip, None)


def get_client_ip(request: Request) -> str:
    """Extract client IP, respecting X-Forwarded-For from local reverse proxy."""
    xff = request.headers.get("x-forwarded-for")
    if xff:
        return xff.split(",")[0].strip()
    if request.client and request.client.host:
        return request.client.host
    return "unknown"


def is_ip_allowed(ip_str: str, allowlist: list[str]) -> bool:
    """Check if IP is allowed when an IP allowlist is configured."""
    if not allowlist:
        return True
    try:
        addr = ipaddress.ip_address(ip_str)
    except ValueError:
        return False
    for entry in allowlist:
        try:
            if "/" in entry:
                if addr in ipaddress.ip_network(entry, strict=False):
                    return True
            else:
                if addr == ipaddress.ip_address(entry):
                    return True
        except ValueError:
            continue
    return False


class AuthManager:
    """FastAPI dependency combining IP allowlist, fail2ban, API key verification, and rate limiting."""

    def __init__(
        self,
        key_store: APIKeyStore,
        security_cfg: SecuritySettings,
        ip_allowlist: list[str],
    ) -> None:
        self.key_store = key_store
        self.security_cfg = security_cfg
        self.ip_allowlist = ip_allowlist
        self.rate_limiter = SlidingWindowRateLimiter()
        self.fail2ban = Fail2BanTracker(
            max_attempts=security_cfg.fail2ban_max_attempts,
            window_sec=security_cfg.fail2ban_window_sec,
            ban_sec=security_cfg.fail2ban_ban_sec,
        )

    def authenticate(self, request: Request) -> APIKeyRecord:
        ip = get_client_ip(request)

        if not is_ip_allowed(ip, self.ip_allowlist):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="IP address not allowed",
            )

        banned, retry_sec = self.fail2ban.is_banned(ip)
        if banned:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Too many failed authentication attempts; temporarily banned",
                headers={"Retry-After": str(retry_sec)},
            )

        raw_key = request.headers.get("X-API-Key")
        if not raw_key:
            auth_hdr = request.headers.get("Authorization", "")
            if auth_hdr.lower().startswith("bearer "):
                raw_key = auth_hdr[7:].strip()
        if not raw_key:
            self.fail2ban.record_failure(ip)
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Missing X-API-Key or Authorization Bearer header",
            )

        record = self.key_store.verify_key(raw_key)
        if record is None:
            now_banned = self.fail2ban.record_failure(ip)
            detail = "Invalid or disabled API key"
            if now_banned:
                detail = "Invalid API key; IP temporarily banned"
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail=detail,
            )

        self.fail2ban.clear_ip(ip)
        allowed, retry_after = self.rate_limiter.check_and_record(
            record.name, record.rate_limit_per_min
        )
        if not allowed:
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail=f"Rate limit exceeded ({record.rate_limit_per_min}/min)",
                headers={"Retry-After": str(retry_after)},
            )

        request.state.api_key_name = record.name
        return record


# ---------------------------------------------------------------------------
# CLI for managing API keys: python -m server.auth <command>
# ---------------------------------------------------------------------------

def _cli_main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Manage MT5 Data API keys")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_create = sub.add_parser("create", help="Create a new API key")
    p_create.add_argument("--name", required=True, help="Human-readable key name")
    p_create.add_argument("--rate-limit", type=int, default=None, help="Requests per minute")

    p_revoke = sub.add_parser("revoke", help="Disable/revoke an API key")
    p_revoke.add_argument("--name", required=True)

    p_enable = sub.add_parser("enable", help="Re-enable a revoked API key")
    p_enable.add_argument("--name", required=True)

    sub.add_parser("list", help="List all API keys (prefixes only)")

    args = parser.parse_args(argv)
    cfg = get_config()
    store = APIKeyStore(
        db_path=cfg.security.key_db_path,
        pepper=cfg.security.api_key_pepper,
        default_rate_limit=cfg.security.default_rate_limit_per_min,
    )

    if args.cmd == "create":
        try:
            key = store.create_key(args.name, args.rate_limit)
        except sqlite3.IntegrityError:
            print(f"Error: Key with name '{args.name}' already exists.", file=sys.stderr)
            return 1
        print(f"Created API key for '{args.name}'. Save it now — it will not be shown again:")
        print(key)
        return 0

    if args.cmd == "revoke":
        if store.set_enabled(args.name, False):
            print(f"Revoked API key '{args.name}'.")
            return 0
        print(f"Key '{args.name}' not found.", file=sys.stderr)
        return 1

    if args.cmd == "enable":
        if store.set_enabled(args.name, True):
            print(f"Enabled API key '{args.name}'.")
            return 0
        print(f"Key '{args.name}' not found.", file=sys.stderr)
        return 1

    if args.cmd == "list":
        rows = store.list_keys()
        if not rows:
            print("No API keys registered.")
            return 0
        for r in rows:
            status_str = "ENABLED" if r["enabled"] else "REVOKED"
            print(
                f"{r['id']:>3} | {r['name']:<20} | {r['key_prefix']}... | "
                f"{r['rate_limit_per_min']}/min | {status_str} | last_used={r['last_used_at']}"
            )
        return 0

    return 0


if __name__ == "__main__":
    raise SystemExit(_cli_main())
