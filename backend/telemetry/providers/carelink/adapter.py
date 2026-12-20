"""Medtronic CareLink ProviderAdapter implementation."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any

from analytics import (
    clear_provider_connection,
    get_or_compute_daily_analytics,
    get_provider_connection,
    get_user_settings,
    mark_provider_connection_expired,
    refresh_walk_analytics_if_needed,
    upsert_glycemic_events,
    upsert_provider_connection,
    upsert_user_settings,
)
from telemetry.providers.garmin.epochs import resolve_sync_date_range
from telemetry.sync_service import sync_carelink_raw_to_overlapping_walks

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
from .normalizer import normalize_carelink_api_payload, parse_carelink_csv

logger = logging.getLogger("walkies")

CARELINK_TOKEN_DIR = ".carelink"


class CareLinkProviderAdapter(ProviderAdapter):
    """Medtronic CareLink cloud + CSV provider adapter."""

    manifest = ProviderManifest(
        id="carelink",
        display_name="Medtronic CareLink",
        category="hybrid",
        description="CGM glucose trace, boluses, basal rates, carbs, and SmartGuard automation states.",
        auth_flow="token_upload",
        capabilities=("cloud_sync", "cgm", "insulin", "csv_import"),
        supports_date_range=True,
        csv_format_label="Medtronic CareLink CSV",
        token_dir_name=CARELINK_TOKEN_DIR,
        connect_help="Upload your CareLink logindata.json token file containing access_token, refresh_token, scope, and client_id.",
    )

    def get_status(self, ctx: ProviderContext) -> ProviderStatus:
        settings = ctx.settings or get_user_settings(ctx.user_sub) or {}
        conn = get_provider_connection(ctx.user_sub, "carelink")
        email = settings.get("carelink_email") or (conn.get("account_label") if conn and conn.get("status") != "disconnected" else None)
        if not email:
            return ProviderStatus(provider_id="carelink", status="disconnected")
        is_expired = has_provider_expired_marker(ctx.data_root, CARELINK_TOKEN_DIR) or bool(conn and conn.get("status") == "expired")
        status_str = "expired" if is_expired else "connected"
        return ProviderStatus(
            provider_id="carelink",
            status=status_str,
            account_label=email,
            last_sync_at=(conn.get("last_sync_at") if conn else None) or (settings.get("last_cgm_sync_at") if settings.get("cgm_provider") == "carelink" else None),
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
        _ = filename
        user_sub = ctx.user_sub
        data_root = ctx.data_root
        carelink_dir = provider_token_dir(data_root, CARELINK_TOKEN_DIR)
        carelink_dir.mkdir(parents=True, exist_ok=True)

        if file_bytes is None and payload and isinstance(payload.get("token_data"), dict):
            file_bytes = json.dumps(payload["token_data"]).encode("utf-8")
        if not file_bytes:
            raise ProviderConfigError("CareLink token JSON file is required.")

        try:
            token_data = json.loads(file_bytes.decode("utf-8"))
        except Exception as exc:
            logger.error(f"CareLink token upload failed: Invalid JSON format for user sub: {user_sub}. Error: {exc}", exc_info=True, extra={"user_sub": user_sub})
            raise ProviderConfigError(f"Invalid JSON file: {exc}") from exc

        for field_name in ("access_token", "refresh_token", "scope", "client_id"):
            if field_name not in token_data:
                logger.warning(f"CareLink token upload failed: Missing required field '{field_name}' for user sub: {user_sub}", extra={"user_sub": user_sub})
                raise ProviderConfigError(f"Missing required field in token file: {field_name}")

        clear_provider_tokenstore(data_root, CARELINK_TOKEN_DIR, remove_dir=False)
        token_path = carelink_dir / "logindata.json"
        token_path.write_bytes(file_bytes)

        # Import via top-level shim so existing tests mocking sys.modules["carelink_client2"] remain compatible
        from carelink_client2 import CareLinkClient

        try:
            client = CareLinkClient(tokenFile=str(token_path))
            if not client.init():
                raise Exception("CareLinkClient initialization failed.")
        except Exception as exc:
            logger.error(f"CareLink connection test failed for user sub: {user_sub}. Error: {exc}", exc_info=True, extra={"user_sub": user_sub})
            if token_path.exists():
                token_path.unlink()
            raise ProviderConfigError(f"CareLink connection test failed: {exc}") from exc

        token_payload = client._get_access_token_payload(token_data)
        username = None
        if token_payload and "token_details" in token_payload:
            username = token_payload["token_details"].get("preferred_username")
        if not username:
            username = "Connected CareLink Account"

        clear_provider_expired_marker(data_root, CARELINK_TOKEN_DIR)
        upsert_provider_connection(
            user_sub,
            "carelink",
            status="connected",
            account_label=username,
            session_expired_at=None,
            error_message=None,
        )
        settings = get_user_settings(user_sub) or {}
        settings["carelink_email"] = username
        upsert_user_settings(user_sub, settings)

        logger.info(f"Successfully configured CareLink integration for username: {username}, user sub: {user_sub}", extra={"user_sub": user_sub})
        return {
            "status": "success",
            "provider_id": "carelink",
            "username": username,
            "account_label": username,
            "session_status": "connected",
        }

    def disconnect(self, ctx: ProviderContext) -> None:
        clear_provider_tokenstore(ctx.data_root, CARELINK_TOKEN_DIR, remove_dir=True)
        clear_provider_connection(ctx.user_sub, "carelink")
        settings = get_user_settings(ctx.user_sub) or {}
        if settings.get("carelink_email"):
            settings["carelink_email"] = None
            upsert_user_settings(ctx.user_sub, settings)

    def sync(self, ctx: ProviderContext, options: dict[str, Any] | None = None) -> SyncResult:
        req = options or {}
        allowed_dates: set[str] | None = None
        start_date_out: str | None = None
        end_date_out: str | None = None
        if req.get("start_date") or req.get("end_date"):
            try:
                date_list = resolve_sync_date_range(
                    start_date=req.get("start_date"),
                    end_date=req.get("end_date"),
                    default_days=7,
                    max_days=30,
                )
                allowed_dates = set(date_list)
                start_date_out = date_list[0]
                end_date_out = date_list[-1]
            except ValueError as exc:
                raise ProviderConfigError(str(exc)) from exc

        user_sub = ctx.user_sub
        data_root = ctx.data_root
        settings = ctx.settings or get_user_settings(user_sub) or {}
        carelink_email = settings.get("carelink_email")
        if not carelink_email:
            raise ProviderConfigError("CareLink not configured.")

        token_path = provider_token_dir(data_root, CARELINK_TOKEN_DIR) / "logindata.json"
        if not token_path.exists():
            write_provider_expired_marker(data_root, CARELINK_TOKEN_DIR, "CareLink token file missing")
            mark_provider_connection_expired(user_sub, "carelink", reason="CareLink token file not found. Please reconnect.", account_label=carelink_email)
            raise ProviderConfigError("CareLink token file not found. Please reconnect.")

        from carelink_client2 import CareLinkClient

        try:
            client = CareLinkClient(tokenFile=str(token_path))
            if not client.init():
                raise Exception("Failed to initialize CareLink client.")
            recent_data = client.getRecentData()
            if not recent_data:
                raise Exception("No data returned from CareLink.")
        except Exception as exc:
            logger.error(f"CareLink connection or data fetch failed for user sub: {user_sub}. Error: {exc}", exc_info=True, extra={"user_sub": user_sub})
            write_provider_expired_marker(data_root, CARELINK_TOKEN_DIR, str(exc))
            mark_provider_connection_expired(
                user_sub,
                "carelink",
                reason=f"CareLink session expired: {exc}",
                account_label=carelink_email,
            )
            raise ProviderAuthError(f"CareLink sync failed: {exc}. Please re-authenticate.") from exc

        if "patientData" in recent_data:
            recent_data = recent_data["patientData"]

        sgs = recent_data.get("sgs", [])
        markers = recent_data.get("markers", [])
        normalized_events = normalize_carelink_api_payload(recent_data, allowed_dates=allowed_dates)

        events_upserted = 0
        if normalized_events:
            events_upserted = upsert_glycemic_events(user_sub, normalized_events)
            linked_by_date: dict[str, list[dict]] = {}
            if ctx.get_user_walk_windows_and_summaries:
                _, linked_by_date = ctx.get_user_walk_windows_and_summaries(user_sub, data_root)
            for d_str in sorted({ev["local_date"] for ev in normalized_events}):
                try:
                    get_or_compute_daily_analytics(
                        user_sub=user_sub,
                        local_date=d_str,
                        force=True,
                        linked_walks=linked_by_date.get(d_str, []),
                    )
                except Exception as exc:
                    logger.warning(f"Failed to recompute daily analytics for {d_str}: {exc}")

        walks_updated: list[dict] = []
        if ctx.iter_walk_dirs and ctx.load_walk_meta and ctx.find_walk_dir and ctx.get_walk_analysis_data and ctx.fit_time_bounds:
            refresh_fn = ctx.refresh_walk_analytics or refresh_walk_analytics_if_needed
            walks_updated = sync_carelink_raw_to_overlapping_walks(
                walk_dirs=ctx.iter_walk_dirs(data_root),
                load_walk_meta_fn=ctx.load_walk_meta,
                find_walk_dir_fn=lambda wid: ctx.find_walk_dir(wid, data_root),
                get_walk_analysis_data_fn=lambda wid, persist_analytics=False: ctx.get_walk_analysis_data(
                    wid,
                    persist_analytics=persist_analytics,
                    data_root=data_root,
                ),
                sgs=sgs,
                markers=markers,
                fit_time_bounds_fn=ctx.fit_time_bounds,
                refresh_walk_analytics_fn=refresh_fn,
            )

        now_iso = datetime.now(timezone.utc).isoformat()
        clear_provider_expired_marker(data_root, CARELINK_TOKEN_DIR)
        upsert_provider_connection(
            user_sub,
            "carelink",
            status="connected",
            account_label=carelink_email,
            last_sync_at=now_iso,
            session_expired_at=None,
            error_message=None,
        )
        settings["last_cgm_sync_at"] = now_iso
        settings["cgm_provider"] = "carelink"
        upsert_user_settings(user_sub, settings)

        return SyncResult(
            provider_id="carelink",
            start_date=start_date_out,
            end_date=end_date_out,
            days_synced=len(allowed_dates) if allowed_dates else 1,
            events_upserted=events_upserted,
            synced_walks=walks_updated,
        )

    def detect_csv(self, csv_text: str) -> bool:
        sample = csv_text.lstrip("\ufeff")[:8192].lower()
        return (
            "sensor glucose" in sample
            or "bolus volume delivered (u)" in sample
            or "bwz carb input" in sample
        )

    def parse_csv(self, csv_text: str, tz_offset_mins: int = 0) -> CsvImportResult:
        events, unit = parse_carelink_csv(csv_text.lstrip("\ufeff"), tz_offset_mins=tz_offset_mins)
        return CsvImportResult(provider_id="carelink", source_unit=unit, events=events)
