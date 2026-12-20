"""Core provider adapter abstractions, manifests, typed exceptions, and tokenstore helpers."""

from __future__ import annotations

import json
import shutil
from abc import ABC, abstractmethod
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable


class ProviderError(Exception):
    """Base exception for provider integration errors."""

    http_status: int = 500


class ProviderConfigError(ProviderError):
    """Raised when a provider is misconfigured, unsupported for an action, or receives invalid input."""

    http_status: int = 400


class ProviderAuthError(ProviderError):
    """Raised when a provider session is expired, revoked, or rejected with 401/403."""

    http_status: int = 401


class ProviderRateLimitError(ProviderError):
    """Raised when an upstream provider rate-limits requests (429)."""

    http_status: int = 429


class ProviderUpstreamError(ProviderError):
    """Raised on non-auth upstream failures (502)."""

    http_status: int = 502


class ProviderTimeoutError(ProviderError):
    """Raised when an upstream authentication or sync call times out (504)."""

    http_status: int = 504


@dataclass(frozen=True)
class ProviderManifest:
    """Static metadata describing a provider's UI and API capabilities."""

    id: str
    display_name: str
    category: str  # 'wearable' | 'cgm' | 'pump' | 'hybrid'
    description: str
    auth_flow: str  # 'credentials_mfa' | 'token_upload' | 'credentials_region' | 'credentials' | 'csv_only'
    capabilities: tuple[str, ...]
    supports_date_range: bool = True
    csv_format_label: str | None = None
    regions: tuple[dict[str, str], ...] = ()
    token_dir_name: str | None = None
    connect_help: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "display_name": self.display_name,
            "category": self.category,
            "description": self.description,
            "auth_flow": self.auth_flow,
            "capabilities": list(self.capabilities),
            "supports_date_range": self.supports_date_range,
            "csv_format_label": self.csv_format_label,
            "regions": [dict(r) for r in self.regions],
            "connect_help": self.connect_help,
        }


@dataclass
class ProviderStatus:
    """Live per-user connection status for a provider."""

    provider_id: str
    status: str = "disconnected"  # 'disconnected' | 'connected' | 'expired'
    account_label: str | None = None
    config: dict[str, Any] = field(default_factory=dict)
    last_sync_at: str | None = None
    session_expired_at: str | None = None
    error_message: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "connected": self.status in ("connected", "expired"),
            "session_expired": self.status == "expired",
            "account_label": self.account_label,
            "config": dict(self.config or {}),
            "last_sync_at": self.last_sync_at,
            "session_expired_at": self.session_expired_at,
            "error_message": self.error_message,
        }


@dataclass
class SyncResult:
    """Uniform result returned from ProviderAdapter.sync()."""

    provider_id: str
    status: str = "ok"
    start_date: str | None = None
    end_date: str | None = None
    days_synced: int = 0
    events_upserted: int = 0
    epochs_upserted: int = 0
    imported: list[dict[str, Any]] = field(default_factory=list)
    synced_walks: list[dict[str, Any]] = field(default_factory=list)
    extra: dict[str, Any] = field(default_factory=dict)

    def to_response(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "status": self.status,
            "provider_id": self.provider_id,
            "start_date": self.start_date,
            "end_date": self.end_date,
            "days_synced": self.days_synced,
            "events_upserted": self.events_upserted,
            "epochs_upserted": self.epochs_upserted,
            "imported": self.imported,
            "synced_walks": self.synced_walks,
        }
        out.update(self.extra)
        return out


@dataclass
class CsvImportResult:
    """Normalized result from ProviderAdapter.parse_csv()."""

    provider_id: str
    source_unit: str
    events: list[dict[str, Any]]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class ProviderContext:
    """Tenant-scoped runtime collaborators injected into provider adapters."""

    user_sub: str
    data_root: Path
    settings: dict[str, Any] = field(default_factory=dict)
    iter_walk_dirs: Callable[[Path], Any] | None = None
    load_walk_meta: Callable[[Path], dict] | None = None
    find_walk_dir: Callable[[str, Path], Path | None] | None = None
    get_walk_analysis_data: Callable[..., Any] | None = None
    get_user_walk_windows_and_summaries: Callable[[str, Path], tuple[list[dict], dict[str, list[dict]]]] | None = None
    import_single_garmin_activity: Callable[..., dict] | None = None
    sync_glycemic_events_to_walks: Callable[..., list[dict]] | None = None
    fit_time_bounds: Callable[[bytes], Any] | None = None
    refresh_walk_analytics: Callable[..., Any] | None = None


# ---------------------------------------------------------------------------
# Shared tenant-isolated tokenstore & expiry marker helpers
# ---------------------------------------------------------------------------


def provider_token_dir(data_root: Path, token_dir_name: str) -> Path:
    return data_root / token_dir_name


def provider_expired_marker(data_root: Path, token_dir_name: str) -> Path:
    return provider_token_dir(data_root, token_dir_name) / ".session_expired"


def clear_provider_tokenstore(data_root: Path, token_dir_name: str | None, *, remove_dir: bool = False) -> None:
    if not token_dir_name:
        return
    tdir = provider_token_dir(data_root, token_dir_name)
    if not tdir.exists():
        return
    if remove_dir:
        shutil.rmtree(tdir, ignore_errors=True)
        return
    for entry in tdir.iterdir():
        try:
            if entry.is_dir():
                shutil.rmtree(entry, ignore_errors=True)
            else:
                entry.unlink()
        except OSError:
            pass


def write_provider_expired_marker(data_root: Path, token_dir_name: str | None, reason: str = "") -> None:
    if not token_dir_name:
        return
    tdir = provider_token_dir(data_root, token_dir_name)
    tdir.mkdir(parents=True, exist_ok=True)
    payload = {
        "expired_at": datetime.now(timezone.utc).isoformat(),
        "reason": str(reason or "Session expired")[:500],
    }
    try:
        provider_expired_marker(data_root, token_dir_name).write_text(json.dumps(payload), encoding="utf-8")
    except OSError:
        pass


def clear_provider_expired_marker(data_root: Path, token_dir_name: str | None) -> None:
    if not token_dir_name:
        return
    marker = provider_expired_marker(data_root, token_dir_name)
    if marker.exists():
        try:
            marker.unlink()
        except OSError:
            pass


def has_provider_expired_marker(data_root: Path, token_dir_name: str | None) -> bool:
    if not token_dir_name:
        return False
    return provider_expired_marker(data_root, token_dir_name).exists()


class ProviderAdapter(ABC):
    """Uniform contract implemented by every Walkies telemetry provider."""

    manifest: ProviderManifest

    @abstractmethod
    def get_status(self, ctx: ProviderContext) -> ProviderStatus:
        """Return live per-user connection & session expiry status."""

    def connect(
        self,
        ctx: ProviderContext,
        payload: dict[str, Any] | None = None,
        file_bytes: bytes | None = None,
        filename: str | None = None,
    ) -> dict[str, Any]:
        """Connect or reconnect a cloud provider."""
        raise ProviderConfigError(
            f"{self.manifest.display_name} supports file import only and does not require cloud sign-in."
        )

    def disconnect(self, ctx: ProviderContext) -> None:
        """Disconnect a cloud provider and delete cached tokens."""
        clear_provider_tokenstore(ctx.data_root, self.manifest.token_dir_name, remove_dir=True)

    def sync(self, ctx: ProviderContext, options: dict[str, Any] | None = None) -> SyncResult:
        """Synchronize cloud telemetry for the given user."""
        raise ProviderConfigError(
            f"{self.manifest.display_name} does not support cloud sync; use CSV import instead."
        )

    def detect_csv(self, csv_text: str) -> bool:
        """Return True if csv_text matches this provider's export format."""
        return False

    def parse_csv(self, csv_text: str, tz_offset_mins: int = 0) -> CsvImportResult:
        """Parse a CSV export into canonical mmol/L glycemic events."""
        raise ProviderConfigError(f"{self.manifest.display_name} does not support CSV telemetry import.")

    def list_activities(self, ctx: ProviderContext, limit: int = 20) -> dict[str, Any]:
        """Optional hook for wearable providers supporting manual activity browsing."""
        raise ProviderConfigError(f"{self.manifest.display_name} does not support activity browsing.")

    def import_activity(self, ctx: ProviderContext, **kwargs: Any) -> dict[str, Any]:
        """Optional hook for wearable providers supporting single-activity import."""
        raise ProviderConfigError(f"{self.manifest.display_name} does not support single-activity import.")
