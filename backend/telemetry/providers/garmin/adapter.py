"""Garmin Connect ProviderAdapter implementation."""

from __future__ import annotations

import logging
import os
import queue
import threading
import time
from datetime import datetime, timezone
from typing import Any

from analytics import (
    clear_provider_connection,
    get_glycemic_events_for_window,
    get_or_compute_daily_analytics,
    get_provider_connection,
    get_user_settings,
    refresh_walk_analytics_if_needed,
    upsert_activity_epochs,
    upsert_daily_wellness_summary,
    upsert_provider_connection,
    upsert_user_settings,
)
from telemetry.activity_types import is_supported_garmin_activity
from telemetry.sync_service import (
    GarminAuthState,
    active_auth_attempts,
    attach_aligning_cgm_to_walk,
)

from ..base import (
    ProviderAdapter,
    ProviderConfigError,
    ProviderContext,
    ProviderManifest,
    ProviderStatus,
    ProviderTimeoutError,
    SyncResult,
)
from .client import (
    GARMIN_TOKEN_DIR_NAME,
    clear_garmin_session_expired,
    clear_garmin_tokenstore,
    classify_garmin_error,
    garmin_token_dir,
    get_garmin_session_status,
    open_garmin_client,
    raise_garmin_upstream_error,
)
from .epochs import fetch_garmin_epochs_for_dates, resolve_sync_date_range

logger = logging.getLogger("walkies")


class GarminProviderAdapter(ProviderAdapter):
    """Wearable provider adapter for Garmin Connect (FIT activities + 15-min epochs + MFA)."""

    manifest = ProviderManifest(
        id="garmin",
        display_name="Garmin Connect",
        category="wearable",
        description="Multi-sport FIT activities and 15-minute intraday step & heart rate epochs.",
        auth_flow="credentials_mfa",
        capabilities=("cloud_sync", "activities", "epochs", "auto_fetch"),
        supports_date_range=True,
        token_dir_name=GARMIN_TOKEN_DIR_NAME,
        connect_help="Credentials are used in-memory only to obtain OAuth session tokens and are never stored in the database.",
    )

    def get_status(self, ctx: ProviderContext) -> ProviderStatus:
        settings = ctx.settings or get_user_settings(ctx.user_sub) or {}
        conn = get_provider_connection(ctx.user_sub, "garmin")
        status_str = get_garmin_session_status(ctx.user_sub, settings, ctx.data_root)
        account_label = settings.get("garmin_email") or (conn.get("account_label") if conn else None)
        if status_str == "disconnected":
            account_label = None
        return ProviderStatus(
            provider_id="garmin",
            status=status_str,
            account_label=account_label,
            config={
                "auto_fetch_garmin": bool(settings.get("auto_fetch_garmin", True)),
                "max_auto_fetch_days": int(settings.get("max_auto_fetch_days", 30)),
            },
            last_sync_at=(conn.get("last_sync_at") if conn else None) or settings.get("last_garmin_sync_at"),
            session_expired_at=conn.get("session_expired_at") if conn and status_str == "expired" else None,
            error_message=conn.get("error_message") if conn and status_str == "expired" else None,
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
        email = (body.get("email") or body.get("username") or "").strip()
        password = body.get("password") or ""
        mfa_code = (body.get("mfa_code") or "").strip()

        user_sub = ctx.user_sub
        data_root = ctx.data_root
        token_store = str(garmin_token_dir(data_root))
        os.makedirs(token_store, exist_ok=True)

        if mfa_code:
            logger.info(f"Received MFA code submission for user sub: {user_sub}", extra={"user_sub": user_sub})
            state = active_auth_attempts.get(user_sub)
            if not state:
                logger.warning(f"MFA submission failed: No active Garmin login session found for user sub: {user_sub}", extra={"user_sub": user_sub})
                raise ProviderConfigError("No active login session. Please restart connect.")
            try:
                state.mfa_code_queue.put(mfa_code, timeout=5)
                state.mfa_received.set()
            except queue.Full:
                logger.warning(f"MFA submission failed: queue full for user sub: {user_sub}", extra={"user_sub": user_sub})
                raise ProviderConfigError("MFA code already submitted or queue full.")

            completed = state.auth_completed.wait(timeout=15)
            if not completed:
                active_auth_attempts.pop(user_sub, None)
                logger.error(f"Garmin MFA login timed out completing MFA authentication for user sub: {user_sub}", extra={"user_sub": user_sub})
                raise ProviderTimeoutError("Garmin login timed out completing MFA authentication.")

            if state.error:
                err = state.error
                active_auth_attempts.pop(user_sub, None)
                logger.error(f"Garmin MFA login worker finished with error for user sub: {user_sub}. Error: {err}", extra={"user_sub": user_sub})
                raise ProviderConfigError(f"Login failed: {err}")

            self._persist_connected(user_sub, data_root, email)
            active_auth_attempts.pop(user_sub, None)
            logger.info(f"Garmin MFA authentication succeeded for user sub: {user_sub}", extra={"user_sub": user_sub})
            return {
                "status": "success",
                "provider_id": "garmin",
                "account_label": email,
                "message": "Successfully authenticated with Garmin!",
                "garmin_session_status": "connected",
                "session_status": "connected",
            }

        logger.info(f"Initiating Garmin login connection trigger for user sub: {user_sub}, email: {email}", extra={"user_sub": user_sub})
        clear_garmin_tokenstore(data_root, remove_dir=False)
        state = GarminAuthState()
        active_auth_attempts[user_sub] = state

        def garmin_login_worker() -> None:
            try:
                from garminconnect import Garmin

                def mfa_callback():
                    state.mfa_requested.set()
                    logger.info(f"Garmin login triggered MFA request for user sub: {user_sub}", extra={"user_sub": user_sub})
                    try:
                        code = state.mfa_code_queue.get(timeout=120)
                        logger.info(f"MFA code received from queue for user sub: {user_sub}, completing login", extra={"user_sub": user_sub})
                        return code
                    except queue.Empty:
                        logger.warning(f"Garmin MFA code input timed out for user sub: {user_sub}", extra={"user_sub": user_sub})
                        raise Exception("MFA validation timed out.")

                client = Garmin(email=email, password=password, prompt_mfa=mfa_callback)
                client.login(tokenstore=token_store)
                state.auth_completed.set()
            except Exception as exc:
                state.error = str(exc)
                logger.error(f"Garmin login worker failed for user sub: {user_sub}. Error: {exc}", exc_info=True, extra={"user_sub": user_sub})
                state.auth_completed.set()

        thread = threading.Thread(target=garmin_login_worker)
        thread.start()

        timeout_s = 20.0
        start_t = time.time()
        while time.time() - start_t < timeout_s:
            if state.mfa_requested.is_set():
                logger.info(f"Garmin login requires MFA challenge for user sub: {user_sub}", extra={"user_sub": user_sub})
                return {"status": "mfa_required", "provider_id": "garmin"}
            if state.auth_completed.is_set():
                break
            time.sleep(0.1)

        if state.auth_completed.is_set():
            if state.error:
                err = state.error
                active_auth_attempts.pop(user_sub, None)
                logger.error(f"Garmin login failed on initial connection for user sub: {user_sub}. Error: {err}", extra={"user_sub": user_sub})
                clean_err = err
                if any(term in err.lower() for term in ["401", "authentication", "credentials", "invalid", "password", "login failed"]):
                    clean_err = "Invalid Garmin email or password. Please verify your credentials and try again."
                raise ProviderConfigError(clean_err)

            self._persist_connected(user_sub, data_root, email)
            active_auth_attempts.pop(user_sub, None)
            logger.info(f"Garmin connection established successfully (no MFA required) for user sub: {user_sub}", extra={"user_sub": user_sub})
            return {
                "status": "success",
                "provider_id": "garmin",
                "account_label": email,
                "garmin_session_status": "connected",
                "session_status": "connected",
            }

        if state.mfa_requested.is_set():
            logger.info(f"Garmin login requires MFA challenge for user sub: {user_sub}", extra={"user_sub": user_sub})
            return {"status": "mfa_required", "provider_id": "garmin"}

        active_auth_attempts.pop(user_sub, None)
        logger.error(f"Garmin login timed out connecting for user sub: {user_sub}", extra={"user_sub": user_sub})
        raise ProviderTimeoutError("Garmin login timed out. Please check your connection and credentials and try again.")

    def _persist_connected(self, user_sub: str, data_root, email: str) -> None:
        settings = get_user_settings(user_sub) or {}
        settings["garmin_email"] = email
        upsert_user_settings(user_sub, settings)
        clear_garmin_session_expired(user_sub, data_root, clear_cooldowns=True)
        upsert_provider_connection(
            user_sub,
            "garmin",
            status="connected",
            account_label=email,
            session_expired_at=None,
            error_message=None,
        )

    def disconnect(self, ctx: ProviderContext) -> None:
        clear_garmin_tokenstore(ctx.data_root, remove_dir=True)
        clear_provider_connection(ctx.user_sub, "garmin")
        settings = get_user_settings(ctx.user_sub) or {}
        if settings.get("garmin_email"):
            settings["garmin_email"] = None
            upsert_user_settings(ctx.user_sub, settings)

    def list_activities(self, ctx: ProviderContext, limit: int = 20) -> dict[str, Any]:
        settings = ctx.settings or get_user_settings(ctx.user_sub) or {}
        garmin_email = settings.get("garmin_email")
        if not garmin_email:
            raise ProviderConfigError("Garmin Connect not configured.")

        client = open_garmin_client(ctx.user_sub, settings, ctx.data_root)
        try:
            activities = client.get_activities(0, min(max(1, limit), 50))
        except Exception as exc:
            raise_garmin_upstream_error(exc, ctx.user_sub, ctx.data_root, account_label=garmin_email, default_prefix="Garmin API call failed")

        clear_garmin_session_expired(ctx.user_sub, ctx.data_root)
        upsert_provider_connection(ctx.user_sub, "garmin", status="connected", account_label=garmin_email, session_expired_at=None, error_message=None)

        imported_activity_ids = set()
        imported_start_times = set()
        if ctx.iter_walk_dirs and ctx.load_walk_meta:
            for walk_dir in ctx.iter_walk_dirs(ctx.data_root):
                meta = ctx.load_walk_meta(walk_dir)
                if meta.get("garmin_activity_id"):
                    imported_activity_ids.add(str(meta["garmin_activity_id"]))
                if meta.get("start_time"):
                    imported_start_times.add(meta["start_time"])

        activity_list = []
        for act in activities:
            act_id = str(act.get("activityId"))
            act_type = act.get("activityType", {}).get("typeKey", "unknown")
            start_time_str = act.get("startTimeLocal") or ""
            start_time_gmt = act.get("startTimeGMT")
            act_date = start_time_str.split(" ")[0] if start_time_str else ""
            already_imported = (act_id in imported_activity_ids) or (bool(start_time_gmt) and start_time_gmt in imported_start_times)

            dist_m = act.get("distance")
            dist_km = round(dist_m / 1000.0, 2) if dist_m is not None else None
            dur_s = act.get("duration")
            dur_min = round(dur_s / 60.0, 1) if dur_s is not None else None

            activity_list.append({
                "activity_id": act_id,
                "name": act.get("activityName") or "Walk",
                "activity_type": act_type,
                "start_time_local": start_time_str,
                "start_time_gmt": start_time_gmt,
                "date": act_date,
                "distance_km": dist_km,
                "duration_min": dur_min,
                "avg_hr": act.get("averageHR"),
                "max_hr": act.get("maxHR"),
                "already_imported": already_imported,
            })

        return {"activities": activity_list, "garmin_email": garmin_email}

    def import_activity(self, ctx: ProviderContext, **kwargs: Any) -> dict[str, Any]:
        settings = ctx.settings or get_user_settings(ctx.user_sub) or {}
        garmin_email = settings.get("garmin_email")
        if not garmin_email:
            raise ProviderConfigError("Garmin Connect not configured.")
        if not ctx.import_single_garmin_activity:
            raise ProviderConfigError("Activity importer is not wired in context.")

        activity_id = kwargs["activity_id"]
        name = kwargs.get("name")
        date = kwargs.get("date")
        client = open_garmin_client(ctx.user_sub, settings, ctx.data_root)

        try:
            imported_walk = ctx.import_single_garmin_activity(
                client=client,
                activity_id=activity_id,
                act_data={
                    "activityId": activity_id,
                    "activityName": name or "Walk",
                    "startTimeLocal": f"{date} 00:00:00" if date else None,
                },
                data_root=ctx.data_root,
                user_sub=ctx.user_sub,
                override_name=name,
                override_date=date,
                carelink_bytes=kwargs.get("carelink_bytes"),
                carelink_filename=kwargs.get("carelink_filename"),
                gpx_bytes=kwargs.get("gpx_bytes"),
                gpx_filename=kwargs.get("gpx_filename"),
            )
        except Exception as exc:
            kind = classify_garmin_error(exc)
            if kind in ("auth", "rate_limit"):
                raise_garmin_upstream_error(exc, ctx.user_sub, ctx.data_root, account_label=garmin_email, default_prefix="Failed to import Garmin activity")
            logger.error(f"Failed to import Garmin activity {activity_id}: {exc}", exc_info=True, extra={"user_sub": ctx.user_sub})
            raise ProviderConfigError(f"Failed to import Garmin activity: {exc}") from exc

        clear_garmin_session_expired(ctx.user_sub, ctx.data_root)
        upsert_provider_connection(ctx.user_sub, "garmin", status="connected", account_label=garmin_email, session_expired_at=None, error_message=None)
        return {"status": "ok", "walk": imported_walk}

    def sync(self, ctx: ProviderContext, options: dict[str, Any] | None = None) -> SyncResult:
        req = options or {}
        start_date_req = req.get("start_date")
        end_date_req = req.get("end_date")
        include_epochs = bool(req.get("include_epochs", True))
        include_walks = bool(req.get("include_walks", True))

        try:
            sync_dates = resolve_sync_date_range(
                start_date=start_date_req,
                end_date=end_date_req,
                default_days=7,
                max_days=30,
            )
        except ValueError as exc:
            raise ProviderConfigError(str(exc)) from exc

        user_sub = ctx.user_sub
        data_root = ctx.data_root
        settings = ctx.settings or get_user_settings(user_sub) or {}
        garmin_email = settings.get("garmin_email")
        if not garmin_email:
            logger.warning(f"Garmin sync aborted: no Garmin email connected for user sub: {user_sub}", extra={"user_sub": user_sub})
            raise ProviderConfigError("Garmin Connect not configured.")

        logger.info(
            f"Starting Garmin sync for user sub: {user_sub} ({sync_dates[0]} to {sync_dates[-1]}, walks={include_walks}, epochs={include_epochs})",
            extra={"user_sub": user_sub},
        )
        client = open_garmin_client(user_sub, settings, data_root)

        imported_walks: list[dict] = []
        if include_walks and hasattr(client, "get_activities"):
            try:
                activities = client.get_activities(0, 10)
            except Exception as exc:
                raise_garmin_upstream_error(exc, user_sub, data_root, account_label=garmin_email, default_prefix="Garmin API call failed")

            for act in activities:
                if not is_supported_garmin_activity(act):
                    continue
                activity_id = act["activityId"]
                start_time_str = act.get("startTimeLocal")
                if not start_time_str:
                    continue
                act_date = start_time_str.split(" ")[0]
                if (start_date_req or end_date_req) and act_date not in sync_dates:
                    continue

                matching_walk_dir = None
                if ctx.iter_walk_dirs and ctx.load_walk_meta:
                    for walk_dir in ctx.iter_walk_dirs(data_root):
                        meta = ctx.load_walk_meta(walk_dir)
                        if meta.get("garmin_activity_id") == str(activity_id) or meta.get("start_time") == act.get("startTimeGMT"):
                            matching_walk_dir = walk_dir
                            break

                if matching_walk_dir is not None:
                    if not list(matching_walk_dir.glob("*.csv")) and ctx.fit_time_bounds:
                        attached = attach_aligning_cgm_to_walk(
                            walk_dir=matching_walk_dir,
                            user_sub=user_sub,
                            get_glycemic_events_fn=get_glycemic_events_for_window,
                            fit_time_bounds_fn=ctx.fit_time_bounds,
                        )
                        if attached and ctx.load_walk_meta and ctx.find_walk_dir and ctx.get_walk_analysis_data:
                            meta = ctx.load_walk_meta(matching_walk_dir)
                            refresh_fn = ctx.refresh_walk_analytics or refresh_walk_analytics_if_needed
                            refresh_fn(
                                meta["id"],
                                force=True,
                                find_walk_dir=lambda wid: ctx.find_walk_dir(wid, data_root),
                                get_walk_analysis_data=lambda wid, persist_analytics=False: ctx.get_walk_analysis_data(
                                    wid,
                                    persist_analytics=persist_analytics,
                                    data_root=data_root,
                                ),
                            )
                            imported_walks.append({"id": meta["id"], "name": meta.get("name"), "date": meta.get("date"), "cgm_updated": True})
                    continue

                if ctx.import_single_garmin_activity:
                    try:
                        walk_info = ctx.import_single_garmin_activity(
                            client=client,
                            activity_id=activity_id,
                            act_data=act,
                            data_root=data_root,
                            user_sub=user_sub,
                        )
                        imported_walks.append(walk_info)
                    except Exception as exc:
                        if classify_garmin_error(exc) in ("auth", "rate_limit"):
                            raise_garmin_upstream_error(exc, user_sub, data_root, account_label=garmin_email, default_prefix="Garmin activity download failed")
                        logger.error(f"Failed to import activity {activity_id}: {exc}", exc_info=True, extra={"user_sub": user_sub})
                        continue

        epochs_upserted = 0
        if include_epochs and ctx.get_user_walk_windows_and_summaries:
            walk_windows, linked_by_date = ctx.get_user_walk_windows_and_summaries(user_sub, data_root)
            try:
                epochs_rows, summary_rows = fetch_garmin_epochs_for_dates(
                    client=client,
                    dates=sync_dates,
                    walk_windows=walk_windows,
                )
            except Exception as exc:
                raise_garmin_upstream_error(exc, user_sub, data_root, account_label=garmin_email, default_prefix="Garmin epoch fetch failed")

            if epochs_rows:
                epochs_upserted = upsert_activity_epochs(user_sub, epochs_rows)
            for s_row in summary_rows:
                upsert_daily_wellness_summary(user_sub, s_row["local_date"], s_row)

            touched_dates = sorted({r["local_date"] for r in epochs_rows} | {r["local_date"] for r in summary_rows})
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
        clear_garmin_session_expired(user_sub, data_root)
        upsert_provider_connection(
            user_sub,
            "garmin",
            status="connected",
            account_label=garmin_email,
            last_sync_at=now_iso,
            session_expired_at=None,
            error_message=None,
        )
        settings["last_garmin_sync_at"] = now_iso
        upsert_user_settings(user_sub, settings)

        return SyncResult(
            provider_id="garmin",
            start_date=sync_dates[0],
            end_date=sync_dates[-1],
            days_synced=len(sync_dates),
            epochs_upserted=epochs_upserted,
            imported=imported_walks,
            extra={
                "imported_activities": imported_walks,
                "walks_imported": imported_walks,
            },
        )
