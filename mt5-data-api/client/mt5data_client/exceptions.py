"""Custom exceptions for mt5data_client."""

from __future__ import annotations

from typing import Optional


class MT5DataError(Exception):
    """Base exception for mt5data_client."""


class AuthError(MT5DataError):
    """Raised on 401/403 authentication or authorization failures."""


class RateLimitError(MT5DataError):
    """Raised on HTTP 429 rate limit exceeded."""

    def __init__(self, message: str, retry_after: Optional[int] = None) -> None:
        super().__init__(message)
        self.retry_after = retry_after


class SymbolNotFound(MT5DataError):
    """Raised on HTTP 404 when the requested symbol is not found."""


class ServerUnavailable(MT5DataError):
    """Raised on HTTP 503 or persistent network/timeout failures."""
