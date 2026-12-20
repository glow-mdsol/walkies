"""Modular telemetry provider registry & default built-in provider registrations.

To add a new integration:
1. Create a package under `backend/telemetry/providers/<provider_id>/` implementing `ProviderAdapter`.
2. Register an instance on `default_registry` below.
3. Add mocked unit tests under `backend/tests/`.
"""

from .base import (
    CsvImportResult,
    ProviderAdapter,
    ProviderAuthError,
    ProviderConfigError,
    ProviderContext,
    ProviderError,
    ProviderManifest,
    ProviderRateLimitError,
    ProviderStatus,
    ProviderTimeoutError,
    ProviderUpstreamError,
    SyncResult,
)
from .carelink import CareLinkProviderAdapter
from .dexcom import DexcomProviderAdapter
from .garmin import GarminProviderAdapter
from .registry import ProviderRegistry
from .tandem import TandemProviderAdapter

default_registry = ProviderRegistry()
default_registry.register(GarminProviderAdapter())
default_registry.register(CareLinkProviderAdapter())
default_registry.register(DexcomProviderAdapter())
default_registry.register(TandemProviderAdapter())

__all__ = [
    "CsvImportResult",
    "ProviderAdapter",
    "ProviderAuthError",
    "ProviderConfigError",
    "ProviderContext",
    "ProviderError",
    "ProviderManifest",
    "ProviderRateLimitError",
    "ProviderRegistry",
    "ProviderStatus",
    "ProviderTimeoutError",
    "ProviderUpstreamError",
    "SyncResult",
    "GarminProviderAdapter",
    "CareLinkProviderAdapter",
    "DexcomProviderAdapter",
    "TandemProviderAdapter",
    "default_registry",
]
