"""macOS-friendly Python client for the MT5 Historical Data API."""

from mt5data_client.client import MT5Data
from mt5data_client.exceptions import (
    AuthError,
    MT5DataError,
    RateLimitError,
    ServerUnavailable,
    SymbolNotFound,
)

__version__ = "1.0.0"
__all__ = [
    "MT5Data",
    "MT5DataError",
    "AuthError",
    "RateLimitError",
    "SymbolNotFound",
    "ServerUnavailable",
]
