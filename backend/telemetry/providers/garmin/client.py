"""Garmin Connect tokenstore lifecycle, session status inspection, and client helpers."""

from __future__ import annotations

import json
import logging
import time
from pathlib import Path

from analytics.db import (
    clear_provider_error_cooldowns,
    get_provider_connection,
    mark_provider_connection_expired,
)

from ..base import (
    ProviderAuthError,
    ProviderConfigError,
    ProviderRateLimitError,
    ProviderUpstreamError,
    clear_provider_expired_marker,
    clear_provider_tokenstore,
    has_provider_expired_marker,
    provider_token_dir,
    write_provider_expired_marker,
)
from .epochs import _is_garmin_rate_limit_error, is_garmin_auth_error

logger = logging.getLogger("walkies")

GARMIN_TOKEN_DIR_NAME = ".garminconnect"
GARMIN_SESSION_EXPIRED_DETAIL = "Garmin Connect session expired. Please reconnect in Settings."


def garmin_token_dir(data_root: Path) -> Path:
    return provider_token_dir(data_root, GARMIN_TOKEN_DIR_NAME)


def clear_garmin_tokenstore(data_root: Path, *, remove_dir: bool = False) -> None:
    clear_provider_tokenstore(data_root, GARMIN_TOKEN_DIR_NAME, remove_dir=remove_dir)


def mark_garmin_session_expired(user_sub: str, data_root: Path, reason: str = "", account_label: str | None = None) -> None:
    write_provider_expired_marker(data_root, GARMIN_TOKEN_DIR_NAME, reason=reason)
    mark_provider_connection_expired(
        user_sub,
        "garmin",
        reason=reason or GARMIN_SESSION_EXPIRED_DETAIL,
        account_label=account_label,
    )


def clear_garmin_session_expired(user_sub: str, data_root: Path, *, clear_cooldowns: bool = False) -> None:
    clear_provider_expired_marker(data_root, GARMIN_TOKEN_DIR_NAME)
    if clear_cooldowns:
        clear_provider_error_cooldowns(user_sub, "garmin")


def get_garmin_session_status(user_sub: str, settings: dict | None, data_root: Path) -> str:
    """Resolve live Garmin session state across DB connection record, expiry marker, and OAuth2 token JSON."""
    conn_row = get_provider_connection(user_sub, "garmin")
    garmin_email = (settings or {}).get("garmin_email") or (conn_row.get("account_label") if conn_row and conn_row.get("status") != "disconnected" else None)
    if not garmin_email:
        return "disconnected"
    if has_provider_expired_marker(data_root, GARMIN_TOKEN_DIR_NAME):
        return "expired"
    if conn_row and conn_row.get("status") == "expired":
        return "expired"
    oauth2_file = garmin_token_dir(data_root) / "oauth2_token.json"
    if oauth2_file.exists():
        try:
            token_data = json.loads(oauth2_file.read_text(encoding="utf-8"))
            refresh_exp = token_data.get("refresh_token_expires_at")
            if isinstance(refresh_exp, (int, float)) and refresh_exp > 0 and refresh_exp < time.time():
                return "expired"
            oauth1_file = garmin_token_dir(data_root) / "oauth1_token.json"
            access_exp = token_data.get("expires_at")
            if not oauth1_file.exists() and isinstance(access_exp, (int, float)) and access_exp > 0 and access_exp < time.time():
                return "expired"
        except Exception:
            return "expired"
    return "connected"


def classify_garmin_error(exc: Exception) -> str:
    if isinstance(exc, ProviderAuthError) or getattr(exc, "status_code", None) == 401 or is_garmin_auth_error(exc):
        return "auth"
    if isinstance(exc, ProviderRateLimitError) or getattr(exc, "status_code", None) == 429 or _is_garmin_rate_limit_error(exc):
        return "rate_limit"
    return "other"


def open_garmin_client(user_sub: str, settings: dict | None, data_root: Path):
    """Instantiate and log into a Garmin client using the tenant's cached tokenstore."""
    garmin_email = (settings or {}).get("garmin_email")
    if not garmin_email:
        conn_row = get_provider_connection(user_sub, "garmin")
        if conn_row and conn_row.get("status") != "disconnected":
            garmin_email = conn_row.get("account_label")
    if not garmin_email:
        logger.warning(f"Garmin client init aborted: no Garmin email connected for user sub: {user_sub}", extra={"user_sub": user_sub})
        raise ProviderConfigError("Garmin Connect not configured.")

    token_store = str(garmin_token_dir(data_root))
    from garminconnect import Garmin

    try:
        logger.info(f"Logging into Garmin using tokenstore at {token_store} for user sub: {user_sub}", extra={"user_sub": user_sub})
        client = Garmin(email=garmin_email, password="")
        client.login(tokenstore=token_store)
        return client
    except Exception as exc:
        logger.error(f"Garmin session authentication failed for user sub: {user_sub}. Error: {exc}", exc_info=True, extra={"user_sub": user_sub})
        mark_garmin_session_expired(user_sub, data_root, reason=str(exc), account_label=garmin_email)
        raise ProviderAuthError(GARMIN_SESSION_EXPIRED_DETAIL) from exc


def raise_garmin_upstream_error(
    exc: Exception,
    user_sub: str,
    data_root: Path,
    *,
    account_label: str | None = None,
    default_prefix: str = "Garmin API call failed",
) -> None:
    if isinstance(exc, (ProviderAuthError, ProviderRateLimitError, ProviderConfigError, ProviderUpstreamError)):
        if isinstance(exc, ProviderAuthError):
            mark_garmin_session_expired(user_sub, data_root, reason=str(exc), account_label=account_label)
        raise exc
    kind = classify_garmin_error(exc)
    if kind == "auth":
        logger.error(
            f"Garmin Connect session expired during API call for user sub: {user_sub}. Error: {exc}",
            exc_info=True,
            extra={"user_sub": user_sub},
        )
        mark_garmin_session_expired(user_sub, data_root, reason=str(exc), account_label=account_label)
        raise ProviderAuthError(GARMIN_SESSION_EXPIRED_DETAIL) from exc
    if kind == "rate_limit":
        logger.warning(
            f"Garmin Connect rate-limited (429) for user sub: {user_sub}. Error: {exc}",
            extra={"user_sub": user_sub},
        )
        raise ProviderRateLimitError("Garmin Connect rate limit reached. Please retry later.") from exc
    logger.error(f"{default_prefix} for user sub: {user_sub}. Error: {exc}", exc_info=True, extra={"user_sub": user_sub})
    raise ProviderUpstreamError(f"{default_prefix}: {exc}") from exc
