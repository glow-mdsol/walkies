"""Backward-compatible shim for `telemetry.providers.garmin.epochs`."""

from .providers.garmin.epochs import (
    _is_garmin_auth_error,
    _is_garmin_rate_limit_error,
    fetch_garmin_epochs_for_dates,
    fetch_garmin_epochs_with_coverage,
    is_garmin_auth_error,
    normalize_garmin_daily_summary,
    normalize_garmin_day_epochs,
    resolve_sync_date_range,
)

__all__ = [
    "_is_garmin_auth_error",
    "_is_garmin_rate_limit_error",
    "fetch_garmin_epochs_for_dates",
    "fetch_garmin_epochs_with_coverage",
    "is_garmin_auth_error",
    "normalize_garmin_daily_summary",
    "normalize_garmin_day_epochs",
    "resolve_sync_date_range",
]
