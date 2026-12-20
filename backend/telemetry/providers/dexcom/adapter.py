"""Dexcom Share / Clarity ProviderAdapter implementation."""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

from analytics import (
    clear_provider_connection,
    get_or_compute_daily_analytics,
    get_provider_connection,
    get_user_settings,
    mark_provider_connection_expired,
    upsert_glycemic_events,
    upsert_provider_connection,
    upsert_user_settings,
)
from telemetry.providers.garmin.epochs import resolve_sync_date_range

from ..base import (
    CsvImportResult,
    ProviderAdapter,
    ProviderAuthError,
    ProviderConfigError,
    ProviderContext,
    ProviderManifest,
    ProviderStatus,
    SyncResult,
    clear_provider_expired_marker,
    clear_provider_tokenstore,
    has_provider_expired_marker,
    provider_token_dir,
    write_provider_expired_marker,
)
from .client import DexcomShareClient, parse_dexcom_clarity_csv

logger = logging.getLogger("walkies")

DEXCOM_TOKEN_DIR = ".dexcom"


class DexcomProviderAdapter(ProviderAdapter):
    """Dexcom Share cloud CGM + Dexcom Clarity CSV provider adapter."""

    manifest = ProviderManifest(
        id="dexcom",
        display_name="Dexcom Share / Clarity",
        category="cgm",
        description="Direct cloud CGM glucose stream (US / OUS) and Dexcom Clarity CSV import.",
        auth_flow="credentials_region",
        capabilities=("cloud_sync", "cgm", "csv_import"),
        supports_date_range=True,
        csv_format_label="Dexcom Clarity CSV (mg/dL or mmol/L)",
        regions=(
            {"value": "ous", "label": "International / Outside US (shareous1.dexcom.com)"},
            {"value": "us", "label": "United States (share2.dexcom.com)"},
        ),
        token_dir_name=DEXCOM_TOKEN_DIR,
        connect_help="Requires Dexcom Share enabled with at least one follower in the Dexcom mobile app.",
    )

    def get_status(self, ctx: ProviderContext) -> ProviderStatus:
        settings = ctx.settings or get_user_settings(ctx.user_sub) or {}
        conn = get_provider_connection(ctx.user_sub, "dexcom")
        username = settings.get("dexcom_username") or (conn.get("account_label") if conn and conn.get("status") != "disconnected" else None)
        if not username:
            return ProviderStatus(provider_id="dexcom", status="disconnected")
        region = settings.get("dexcom_region") or (conn.get("config") or {}).get("region") or "ous"
        is_expired = has_provider_expired_marker(ctx.data_root, DEXCOM_TOKEN_DIR) or bool(conn and conn.get("status") == "expired")
        status_str = "expired" if is_expired else "connected"
        return ProviderStatus(
            provider_id="dexcom",
            status=status_str,
            account_label=username,
            config={"region": region},
            last_sync_at=(conn.get("last_sync_at") if conn else None) or (settings.get("last_cgm_sync_at") if settings.get("cgm_provider") == "dexcom" else None),
            session_expired_at=conn.get("session_expired_at") if conn and is_expired else None,
            error_message=conn.get("error_message") if conn and is_expired else None,
        )

    def connect(
        self,
        ctx: ProviderContext,
        payload: dict[str, Any] | None = None,
        file_bytes: bytes | None = None,
        filename: str | None = None,
    ) -> dict[str, Any]:
        _ = (file_bytes, filename)
        body = payload or {}
        username = (body.get("username") or body.get("email") or "").strip()
        password = body.get("password") or ""
        region = (body.get("region") or "ous").strip().lower()
        if region not in ("us", "ous"):
            raise ProviderConfigError("region must be 'us' or 'ous'")
        if not username or not password:
            raise ProviderConfigError("Dexcom username and password are required.")

        user_sub = ctx.user_sub
        data_root = ctx.data_root
        clear_provider_tokenstore(data_root, DEXCOM_TOKEN_DIR, remove_dir=False)
        token_path = provider_token_dir(data_root, DEXCOM_TOKEN_DIR) / "session.json"

        try:
            client = DexcomShareClient(
                username=username,
                password=password,
                region=region,
                token_path=token_path,
            )
            session_id = client.authenticate()
        except Exception as exc:
            logger.error(f"Dexcom login failed for user {user_sub}: {exc}", exc_info=True, extra={"user_sub": user_sub})
            raise ProviderConfigError(f"Dexcom authentication failed: {exc}") from exc

        clear_provider_expired_marker(data_root, DEXCOM_TOKEN_DIR)
        upsert_provider_connection(
            user_sub,
            "dexcom",
            status="connected",
            account_label=username,
            config={"region": region},
            session_expired_at=None,
            error_message=None,
        )
        settings = get_user_settings(user_sub) or {}
        settings["dexcom_username"] = username
        settings["dexcom_region"] = region
        settings["cgm_provider"] = "dexcom"
        upsert_user_settings(user_sub, settings)

        return {
            "status": "success",
            "provider_id": "dexcom",
            "username": username,
            "account_label": username,
            "region": region,
            "session_id": session_id,
            "session_status": "connected",
        }

    def disconnect(self, ctx: ProviderContext) -> None:
        clear_provider_tokenstore(ctx.data_root, DEXCOM_TOKEN_DIR, remove_dir=True)
        clear_provider_connection(ctx.user_sub, "dexcom")
        settings = get_user_settings(ctx.user_sub) or {}
        if settings.get("dexcom_username"):
            settings["dexcom_username"] = None
            upsert_user_settings(ctx.user_sub, settings)

    def sync(self, ctx: ProviderContext, options: dict[str, Any] | None = None) -> SyncResult:
        req = options or {}
        try:
            sync_dates = resolve_sync_date_range(
                start_date=req.get("start_date"),
                end_date=req.get("end_date"),
                default_days=7,
                max_days=30,
            )
        except ValueError as exc:
            raise ProviderConfigError(str(exc)) from exc

        user_sub = ctx.user_sub
        data_root = ctx.data_root
        settings = ctx.settings or get_user_settings(user_sub) or {}
        username = settings.get("dexcom_username")
        region = settings.get("dexcom_region") or "ous"
        if not username:
            raise ProviderConfigError("Dexcom Share not configured. Please connect in Settings.")

        token_path = provider_token_dir(data_root, DEXCOM_TOKEN_DIR) / "session.json"
        if not token_path.exists():
            write_provider_expired_marker(data_root, DEXCOM_TOKEN_DIR, "Dexcom session file missing")
            mark_provider_connection_expired(user_sub, "dexcom", reason="Dexcom session file not found. Please reconnect.", account_label=username)
            raise ProviderConfigError("Dexcom session file not found. Please reconnect.")

        try:
            client = DexcomShareClient(
                username=username,
                region=region,
                token_path=token_path,
            )
            minutes = len(sync_dates) * 1440
            max_count = len(sync_dates) * 288
            events = client.fetch_glucose_readings(
                minutes=minutes,
                max_count=max_count,
                allowed_dates=set(sync_dates) if (req.get("start_date") or req.get("end_date")) else None,
            )
        except Exception as exc:
            logger.error(f"Dexcom sync failed for user {user_sub}: {exc}", exc_info=True, extra={"user_sub": user_sub})
            write_provider_expired_marker(data_root, DEXCOM_TOKEN_DIR, str(exc))
            mark_provider_connection_expired(
                user_sub,
                "dexcom",
                reason=f"Dexcom session expired: {exc}",
                account_label=username,
            )
            raise ProviderAuthError(f"Dexcom sync failed: {exc}") from exc

        events_upserted = upsert_glycemic_events(user_sub, events) if events else 0
        walks_updated: list[dict] = []
        if ctx.sync_glycemic_events_to_walks:
            walks_updated = ctx.sync_glycemic_events_to_walks(
                user_sub,
                data_root,
                events,
                csv_filename="dexcom_sync.csv",
            )

        linked_by_date: dict[str, list[dict]] = {}
        if ctx.get_user_walk_windows_and_summaries:
            _, linked_by_date = ctx.get_user_walk_windows_and_summaries(user_sub, data_root)
        touched_dates = sorted({ev["local_date"] for ev in events})
        for d_str in touched_dates:
            try:
                get_or_compute_daily_analytics(
                    user_sub=user_sub,
                    local_date=d_str,
                    force=True,
                    linked_walks=linked_by_date.get(d_str, []),
                )
            except Exception as exc:
                logger.warning(f"Failed to recompute daily analytics for {d_str}: {exc}")

        now_iso = datetime.now(timezone.utc).isoformat()
        clear_provider_expired_marker(data_root, DEXCOM_TOKEN_DIR)
        upsert_provider_connection(
            user_sub,
            "dexcom",
            status="connected",
            account_label=username,
            config={"region": region},
            last_sync_at=now_iso,
            session_expired_at=None,
            error_message=None,
        )
        settings["last_cgm_sync_at"] = now_iso
        upsert_user_settings(user_sub, settings)

        return SyncResult(
            provider_id="dexcom",
            start_date=sync_dates[0],
            end_date=sync_dates[-1],
            days_synced=len(sync_dates),
            events_upserted=events_upserted,
            synced_walks=walks_updated,
            extra={"days_updated": len(touched_dates)},
        )

    def detect_csv(self, csv_text: str) -> bool:
        sample = csv_text.lstrip("\ufeff")[:8192].lower()
        return "timestamp (yyyy-mm-ddthh:mm:ss)" in sample or (
            "event type" in sample and "glucose value" in sample
        )

    def parse_csv(self, csv_text: str, tz_offset_mins: int = 0) -> CsvImportResult:
        events, unit = parse_dexcom_clarity_csv(csv_text.lstrip("\ufeff"), tz_offset_mins=tz_offset_mins)
        return CsvImportResult(provider_id="dexcom", source_unit=unit, events=events)
