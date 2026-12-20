"""Backward-compatible shim for `telemetry.providers.dexcom.client`."""

import httpx  # noqa: F401 - preserved for tests patching telemetry.dexcom_client.httpx

from .providers.dexcom.client import (
    DexcomShareClient,
    normalize_dexcom_share_items,
    parse_dexcom_clarity_csv,
)

__all__ = [
    "DexcomShareClient",
    "httpx",
    "normalize_dexcom_share_items",
    "parse_dexcom_clarity_csv",
]
