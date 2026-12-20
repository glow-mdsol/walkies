"""Garmin Connect provider package."""

from .adapter import GarminProviderAdapter
from .client import (
    GARMIN_SESSION_EXPIRED_DETAIL,
    GARMIN_TOKEN_DIR_NAME,
    classify_garmin_error,
    clear_garmin_session_expired,
    clear_garmin_tokenstore,
    garmin_token_dir,
    get_garmin_session_status,
    mark_garmin_session_expired,
    open_garmin_client,
    raise_garmin_upstream_error,
)
from .epochs import (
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
    "GarminProviderAdapter",
    "GARMIN_SESSION_EXPIRED_DETAIL",
    "GARMIN_TOKEN_DIR_NAME",
    "classify_garmin_error",
    "clear_garmin_session_expired",
    "clear_garmin_tokenstore",
    "garmin_token_dir",
    "get_garmin_session_status",
    "mark_garmin_session_expired",
    "open_garmin_client",
    "raise_garmin_upstream_error",
    "_is_garmin_auth_error",
    "_is_garmin_rate_limit_error",
    "fetch_garmin_epochs_for_dates",
    "fetch_garmin_epochs_with_coverage",
    "is_garmin_auth_error",
    "normalize_garmin_daily_summary",
    "normalize_garmin_day_epochs",
    "resolve_sync_date_range",
]
