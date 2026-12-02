"""Synchronization orchestration helpers for Garmin Connect, CareLink, Dexcom, and CSV imports."""

from __future__ import annotations

import csv
import io
import json
import logging
import queue
import threading
import uuid
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Iterable

from analytics import (
    get_cached_analytics_row,
    get_glycemic_events_for_window,
    refresh_walk_analytics_if_needed,
)
from telemetry.activity_types import (
    classify_modality,
    detect_is_indoor,
    is_supported_garmin_activity,
    normalize_garmin_type_key,
)
from telemetry.walk_parsers import _fit_activity_metadata, _fit_file_identity, _fit_time_bounds

from garminconnect import Garmin


logger = logging.getLogger("walkies")


def _extract_fit_bytes(raw_bytes: bytes) -> bytes:
    """Extract .fit bytes from raw download payload, which may be a ZIP archive from Garmin Connect."""
    if raw_bytes.startswith(b"PK\x03\x04") or zipfile.is_zipfile(io.BytesIO(raw_bytes)):
        try:
            with zipfile.ZipFile(io.BytesIO(raw_bytes)) as zf:
                for name in zf.namelist():
                    if name.lower().endswith(".fit"):
                        return zf.read(name)
        except Exception as e:
            logger.warning(f"Failed to extract zip file from Garmin download: {e}")
    return raw_bytes


class GarminAuthState:
    def __init__(self):
        self.mfa_code_queue = queue.Queue(maxsize=1)
        self.mfa_requested = threading.Event()
        self.mfa_received = threading.Event()
        self.auth_completed = threading.Event()
        self.error = None


active_auth_attempts: dict[str, GarminAuthState] = {}

_active_garmin_fetches: dict[str, threading.Event] = {}
_active_garmin_fetches_lock = threading.Lock()


class InFlightFetchGuard:
    """Context manager for in-flight deduplication of Garmin fetches per (user_sub, provider, date)."""

    def __init__(self, key: str):
        self.key = key
        self.acquired = False

    def __enter__(self) -> bool:
        with _active_garmin_fetches_lock:
            if self.key in _active_garmin_fetches:
                return False
            evt = threading.Event()
            _active_garmin_fetches[self.key] = evt
            self.acquired = True
            return True

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self.acquired:
            with _active_garmin_fetches_lock:
                evt = _active_garmin_fetches.pop(self.key, None)
                if evt:
                    evt.set()


def is_garmin_fetch_in_progress(user_sub: str, date_or_range: str, provider: str = "garmin") -> bool:
    """Check if an upstream fetch is already running for the given user, provider, and date."""
    key = f"{user_sub}:{provider}:{date_or_range}"
    with _active_garmin_fetches_lock:
        return key in _active_garmin_fetches


def acquire_garmin_fetch_lock(user_sub: str, date_or_range: str, provider: str = "garmin") -> InFlightFetchGuard:
    """Return an InFlightFetchGuard for deduplicating upstream requests."""
    key = f"{user_sub}:{provider}:{date_or_range}"
    return InFlightFetchGuard(key)


def get_user_walk_windows_and_summaries(
    walk_dirs: list[Path],
    load_walk_meta_fn: Callable[[Path], dict],
    fit_time_bounds_fn: Callable = _fit_time_bounds,
) -> tuple[list[dict], dict[str, list[dict]]]:
    """Build walk time windows (for 15-min epoch deduplication) and per-date linked walk summaries."""
    walk_windows: list[dict] = []
    linked_by_date: dict[str, list[dict]] = {}

    for walk_dir in walk_dirs:
        meta = load_walk_meta_fn(walk_dir)
        walk_id = meta.get("id") or walk_dir.name
        walk_date = meta.get("date") or walk_dir.parent.name
        walk_name = meta.get("name") or "Walk"
        start_iso = meta.get("start_time")

        fit_files = list(walk_dir.glob("*.fit"))
        start_dt = None
        end_dt = None
        if fit_files:
            try:
                start_dt, end_dt = fit_time_bounds_fn(fit_files[0].read_bytes())
            except Exception:
                start_dt, end_dt = None, None

        if start_dt is None and start_iso:
            try:
                start_dt = datetime.fromisoformat(str(start_iso).replace("Z", "+00:00"))
                if start_dt.tzinfo is None:
                    start_dt = start_dt.replace(tzinfo=timezone.utc)
            except ValueError:
                start_dt = None

        cached = get_cached_analytics_row(walk_id)
        metrics = (cached or {}).get("metrics") or {}
        if end_dt is None and start_dt is not None:
            dur_h = metrics.get("duration_h")
            dur_s = float(dur_h) * 3600.0 if dur_h else 3600.0
            end_dt = start_dt + timedelta(seconds=dur_s)

        if start_dt and end_dt:
            walk_windows.append({
                "walk_id": walk_id,
                "date": walk_date,
                "start_utc": start_dt,
                "end_utc": end_dt,
            })

        linked_by_date.setdefault(walk_date, []).append({
            "id": walk_id,
            "name": walk_name,
            "start_time": start_dt.isoformat() if start_dt else start_iso,
            "end_time": end_dt.isoformat() if end_dt else meta.get("end_time"),
            "distance_km": metrics.get("distance_km"),
            "duration_h": metrics.get("duration_h"),
            "tir_pct": metrics.get("tir_pct"),
            "bg_delta": metrics.get("bg_delta"),
            "sport_type": meta.get("sport_type") or "walking",
            "sub_sport": meta.get("sub_sport"),
            "modality": meta.get("modality") or "aerobic",
            "is_indoor": bool(meta.get("is_indoor", False)),
        })

    return walk_windows, linked_by_date


def attach_aligning_cgm_to_walk(
    walk_dir: Path,
    user_sub: str,
    fit_start_dt: datetime | None = None,
    fit_end_dt: datetime | None = None,
    get_glycemic_events_fn: Callable = get_glycemic_events_for_window,
    fit_time_bounds_fn: Callable = _fit_time_bounds,
    csv_filename: str = "cgm_sync.csv",
    context_window_mins_before: int = 30,
    context_window_mins_after: int = 60,
) -> bool:
    """Find and attach aligning CGM/glycemic data from the database to a walk directory as a CSV.

    Returns True if aligning CGM events were found and written, False otherwise.
    """
    if not walk_dir.exists() or not walk_dir.is_dir():
        return False

    # If any CSV already exists in the walk directory, don't overwrite
    if list(walk_dir.glob("*.csv")):
        return False

    if fit_start_dt is None or fit_end_dt is None:
        fit_files = list(walk_dir.glob("*.fit"))
        if fit_files:
            try:
                fit_start_dt, fit_end_dt = fit_time_bounds_fn(fit_files[0].read_bytes())
            except Exception:
                fit_start_dt, fit_end_dt = None, None

    if fit_start_dt is None:
        meta_path = walk_dir / "meta.json"
        if meta_path.exists():
            try:
                meta = json.loads(meta_path.read_text(encoding="utf-8"))
                st_iso = meta.get("start_time")
                if st_iso:
                    fit_start_dt = datetime.fromisoformat(str(st_iso).replace("Z", "+00:00"))
                    if fit_end_dt is None:
                        fit_end_dt = fit_start_dt + timedelta(hours=1)
            except Exception:
                pass

    if fit_start_dt is None or fit_end_dt is None:
        return False

    if fit_start_dt.tzinfo is None:
        fit_start_dt = fit_start_dt.replace(tzinfo=timezone.utc)
    if fit_end_dt.tzinfo is None:
        fit_end_dt = fit_end_dt.replace(tzinfo=timezone.utc)

    pad_start = fit_start_dt - timedelta(minutes=context_window_mins_before)
    pad_end = fit_end_dt + timedelta(minutes=context_window_mins_after)

    # Query candidate events by date range to ensure comprehensive coverage across day boundaries
    start_date_str = (pad_start.date() - timedelta(days=1)).strftime("%Y-%m-%d")
    end_date_str = (pad_end.date() + timedelta(days=1)).strftime("%Y-%m-%d")
    try:
        candidate_events = get_glycemic_events_fn(user_sub, start_date_str, end_date_str)
    except Exception as e:
        logger.warning(f"Error querying glycemic events by date for {user_sub}: {e}")
        candidate_events = []

    if not candidate_events:
        # Fallback to querying with exact ISO timestamps
        try:
            start_iso = pad_start.strftime("%Y-%m-%dT%H:%M:%SZ")
            end_iso = pad_end.strftime("%Y-%m-%dT%H:%M:%SZ")
            candidate_events = get_glycemic_events_fn(user_sub, start_iso, end_iso)
        except Exception:
            candidate_events = []

    if not candidate_events:
        return False

    matching_events: list[tuple[datetime, dict]] = []
    for ev in candidate_events:
        ts_str = str(ev.get("timestamp_utc", "")).replace("Z", "+00:00")
        try:
            dt = datetime.fromisoformat(ts_str)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            if pad_start <= dt <= pad_end:
                matching_events.append((dt, ev))
        except Exception:
            continue

    # Must contain at least one CGM glucose reading to be considered valid CGM alignment
    has_cgm = any(
        ev.get("event_type") == "cgm" and ev.get("bg_mmol") is not None
        for _, ev in matching_events
    )
    if not matching_events or not has_cgm:
        return False

    matching_events.sort(key=lambda pair: pair[0])
    headers = [
        "Index",
        "Date",
        "Time",
        "Sensor Glucose (mmol/L)",
        "Basal Rate (U/h)",
        "Bolus Volume Delivered (U)",
        "Suspend",
        "Auto Mode",
    ]
    csv_path = walk_dir / csv_filename
    with csv_path.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        for idx, (dt, ev) in enumerate(matching_events, start=1):
            ev_type = ev.get("event_type")
            writer.writerow([
                idx,
                dt.strftime("%Y/%m/%d"),
                dt.strftime("%H:%M:%S"),
                ev.get("bg_mmol") if ev_type == "cgm" and ev.get("bg_mmol") is not None else "",
                ev.get("basal_rate_u_hr") if ev_type == "basal" and ev.get("basal_rate_u_hr") is not None else "",
                ev.get("bolus_units") if ev_type == "bolus" and ev.get("bolus_units") is not None else "",
                ev.get("pump_state") if ev_type == "pump_state" and ev.get("pump_state") else "",
                "",
            ])

    meta_path = walk_dir / "meta.json"
    if meta_path.exists():
        try:
            meta = json.loads(meta_path.read_text(encoding="utf-8"))
            meta["carelink_reused_from"] = None
            meta["carelink_start_time"] = fit_start_dt.isoformat()
            meta["carelink_end_time"] = fit_end_dt.isoformat()
            meta["cgm_source"] = "database"
            meta_path.write_text(json.dumps(meta), encoding="utf-8")
        except Exception as exc:
            logger.warning(f"Failed to update meta.json in {walk_dir}: {exc}")

    logger.info(f"Attached {len(matching_events)} aligning glycemic events ({csv_filename}) to walk at {walk_dir}")
    return True


def import_single_garmin_activity(
    client,
    activity_id: str | int,
    act_data: dict | None,
    data_root: Path,
    user_sub: str,
    find_reusable_carelink_fn: Callable,
    find_walk_dir_fn: Callable[[str], Path | None],
    get_walk_analysis_data_fn: Callable,
    fit_time_bounds_fn: Callable = _fit_time_bounds,
    fit_file_identity_fn: Callable = _fit_file_identity,
    refresh_walk_analytics_fn: Callable = refresh_walk_analytics_if_needed,
    get_glycemic_events_fn: Callable = get_glycemic_events_for_window,
    override_name: str | None = None,
    override_date: str | None = None,
    carelink_bytes: bytes | None = None,
    carelink_filename: str | None = None,
    gpx_bytes: bytes | None = None,
    gpx_filename: str | None = None,
) -> dict:
    activity_id_str = str(activity_id)
    if not act_data:
        try:
            act_data = client.get_activity(activity_id)
        except Exception:
            act_data = {}

    start_time_str = act_data.get("startTimeLocal") or ""
    act_date = (
        override_date.strip()
        if override_date and override_date.strip()
        else (start_time_str.split(" ")[0] if start_time_str else datetime.now(timezone.utc).strftime("%Y-%m-%d"))
    )
    fmt_enum = getattr(client, "ActivityDownloadFormat", getattr(Garmin, "ActivityDownloadFormat", None))
    dl_fmt = getattr(fmt_enum, "ORIGINAL", getattr(fmt_enum, "FIT", None)) if fmt_enum else None
    fit_data = client.download_activity(activity_id, dl_fmt=dl_fmt) if dl_fmt is not None else client.download_activity(activity_id)
    fit_data = _extract_fit_bytes(fit_data)
    fit_start_dt, fit_end_dt = fit_time_bounds_fn(fit_data)
    fit_identity = fit_file_identity_fn(fit_data)

    date_dir = data_root / act_date
    date_dir.mkdir(exist_ok=True)
    act_type_raw = act_data.get("activityType")
    if isinstance(act_type_raw, dict):
        act_type_key = act_type_raw.get("typeKey")
    else:
        act_type_key = act_type_raw

    fit_meta = _fit_activity_metadata(fit_data, garmin_type_key=act_type_key)
    if not fit_meta.get("session") and act_type_key:
        g_sport, g_sub = normalize_garmin_type_key(act_type_key)
        fit_meta["sport_type"] = g_sport
        fit_meta["sub_sport"] = g_sub
        fit_meta["modality_auto"] = classify_modality(g_sport, g_sub)
        fit_meta["modality"] = fit_meta["modality_auto"]
        fit_meta["is_indoor"] = detect_is_indoor(g_sport, g_sub, track=None, distance_m=act_data.get("distance"))

    act_name = (
        override_name.strip()
        if override_name and override_name.strip()
        else (act_data.get("activityName") or fit_meta["sport_type"].replace("_", " ").title()).strip()
    )
    walk_id = str(uuid.uuid4())
    walk_dir = date_dir / walk_id
    walk_dir.mkdir(exist_ok=False)

    logger.info(
        f"Importing Garmin activity {activity_id_str} ({fit_meta['sport_type']}/{fit_meta['modality']}) as Activity ID {walk_id} in {walk_dir}",
        extra={"user_sub": user_sub},
    )
    (walk_dir / f"activity_{activity_id_str}.fit").write_bytes(fit_data)

    reused_carelink_from = None
    carelink_start_time = None
    carelink_end_time = None
    cgm_source = None

    if carelink_bytes and carelink_filename:
        safe_carelink_name = Path(carelink_filename).name
        if not safe_carelink_name.lower().endswith(".csv"):
            safe_carelink_name += ".csv"
        (walk_dir / safe_carelink_name).write_bytes(carelink_bytes)
    else:
        # 1. First, check if there is any aligning CGM data in the database for the walk's time window
        attached = attach_aligning_cgm_to_walk(
            walk_dir=walk_dir,
            user_sub=user_sub,
            fit_start_dt=fit_start_dt,
            fit_end_dt=fit_end_dt,
            get_glycemic_events_fn=get_glycemic_events_fn,
            fit_time_bounds_fn=fit_time_bounds_fn,
        )
        if attached:
            cgm_source = "database"
            carelink_start_time = fit_start_dt.isoformat() if fit_start_dt is not None else None
            carelink_end_time = fit_end_dt.isoformat() if fit_end_dt is not None else None
        else:
            # 2. Fallback to checking for reusable CareLink CSV from another walk
            reused_carelink = find_reusable_carelink_fn(fit_start_dt, fit_end_dt, data_root=data_root)
            if reused_carelink is not None:
                reused_csv_path, reused_meta = reused_carelink
                reused_carelink_from = reused_meta["id"]
                carelink_start_time = reused_meta.get("carelink_start_time")
                carelink_end_time = reused_meta.get("carelink_end_time")
                (walk_dir / reused_csv_path.name).write_bytes(reused_csv_path.read_bytes())

    if gpx_bytes and gpx_filename:
        safe_gpx_name = Path(gpx_filename).name
        if not safe_gpx_name.lower().endswith(".gpx"):
            safe_gpx_name += ".gpx"
        (walk_dir / safe_gpx_name).write_bytes(gpx_bytes)

    meta = {
        "id": walk_id,
        "date": act_date,
        "name": act_name,
        "start_time": fit_start_dt.isoformat() if fit_start_dt is not None else None,
        "end_time": fit_end_dt.isoformat() if fit_end_dt is not None else None,
        "sport_type": fit_meta["sport_type"],
        "sub_sport": fit_meta["sub_sport"],
        "modality": fit_meta["modality"],
        "modality_auto": fit_meta["modality_auto"],
        "modality_override": None,
        "modality_source": "auto",
        "is_indoor": bool(fit_meta["is_indoor"]),
        "fit_identity": fit_identity,
        "garmin_activity_id": activity_id_str,
        "rating": 3,
    }
    if cgm_source is not None:
        meta["cgm_source"] = cgm_source
        meta["carelink_start_time"] = carelink_start_time
        meta["carelink_end_time"] = carelink_end_time
    elif reused_carelink_from is not None:
        meta["carelink_reused_from"] = reused_carelink_from
        meta["carelink_start_time"] = carelink_start_time
        meta["carelink_end_time"] = carelink_end_time

    (walk_dir / "meta.json").write_text(json.dumps(meta), encoding="utf-8")

    refresh_walk_analytics_fn(
        walk_id,
        force=True,
        find_walk_dir=find_walk_dir_fn,
        get_walk_analysis_data=get_walk_analysis_data_fn,
    )
    return {
        "id": walk_id,
        "name": act_name,
        "date": act_date,
        "sport_type": fit_meta["sport_type"],
        "sub_sport": fit_meta["sub_sport"],
        "modality": fit_meta["modality"],
        "is_indoor": bool(fit_meta["is_indoor"]),
    }


def sync_glycemic_events_to_overlapping_walks(
    walk_dirs: list[Path],
    load_walk_meta_fn: Callable[[Path], dict],
    find_walk_dir_fn: Callable[[str], Path | None],
    get_walk_analysis_data_fn: Callable,
    events: list[dict],
    csv_filename: str = "carelink_sync.csv",
    fit_time_bounds_fn: Callable = _fit_time_bounds,
    refresh_walk_analytics_fn: Callable = refresh_walk_analytics_if_needed,
) -> list[dict]:
    """Write overlapping normalized glycemic_events into walk directories so individual walk charts update."""
    if not events or not walk_dirs:
        return []

    parsed_events: list[tuple[datetime, dict]] = []
    for ev in events:
        try:
            dt = datetime.fromisoformat(str(ev["timestamp_utc"]).replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            parsed_events.append((dt, ev))
        except Exception:
            continue

    if not parsed_events:
        return []

    walks_updated: list[dict] = []
    headers = [
        "Index",
        "Date",
        "Time",
        "Sensor Glucose (mmol/L)",
        "Basal Rate (U/h)",
        "Bolus Volume Delivered (U)",
        "Suspend",
        "Auto Mode",
    ]

    for walk_dir in walk_dirs:
        meta = load_walk_meta_fn(walk_dir)
        start_time_iso = meta.get("start_time")
        if not start_time_iso:
            continue
        try:
            walk_start = datetime.fromisoformat(str(start_time_iso).replace("Z", "+00:00"))
            if walk_start.tzinfo is None:
                walk_start = walk_start.replace(tzinfo=timezone.utc)
        except ValueError:
            continue

        fit_files = list(walk_dir.glob("*.fit"))
        if not fit_files:
            walk_end = walk_start + timedelta(hours=1)
        else:
            try:
                fit_start, fit_end = fit_time_bounds_fn(fit_files[0].read_bytes())
            except Exception:
                fit_start, fit_end = None, None
            walk_start = fit_start if fit_start is not None else walk_start
            walk_end = fit_end if fit_end is not None else (walk_start + timedelta(hours=1))

        pad_start = walk_start - timedelta(minutes=30)
        pad_end = walk_end + timedelta(minutes=60)

        window_events = [(dt, ev) for dt, ev in parsed_events if pad_start <= dt <= pad_end]
        if not window_events:
            continue

        window_events.sort(key=lambda pair: pair[0])
        csv_path = walk_dir / csv_filename
        with csv_path.open("w", encoding="utf-8-sig", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(headers)
            for idx, (dt, ev) in enumerate(window_events, start=1):
                ev_type = ev.get("event_type")
                writer.writerow([
                    idx,
                    dt.strftime("%Y/%m/%d"),
                    dt.strftime("%H:%M:%S"),
                    ev.get("bg_mmol") if ev_type == "cgm" and ev.get("bg_mmol") is not None else "",
                    ev.get("basal_rate_u_hr") if ev_type == "basal" and ev.get("basal_rate_u_hr") is not None else "",
                    ev.get("bolus_units") if ev_type == "bolus" and ev.get("bolus_units") is not None else "",
                    ev.get("pump_state") if ev_type == "pump_state" and ev.get("pump_state") else "",
                    "",
                ])

        meta["carelink_reused_from"] = None
        meta["carelink_start_time"] = walk_start.isoformat()
        meta["carelink_end_time"] = walk_end.isoformat()
        (walk_dir / "meta.json").write_text(json.dumps(meta), encoding="utf-8")

        refresh_walk_analytics_fn(
            meta["id"],
            force=True,
            find_walk_dir=find_walk_dir_fn,
            get_walk_analysis_data=get_walk_analysis_data_fn,
        )
        walks_updated.append({"id": meta["id"], "name": meta.get("name"), "date": meta.get("date")})

    return walks_updated


def sync_carelink_raw_to_overlapping_walks(
    walk_dirs: list[Path],
    load_walk_meta_fn: Callable[[Path], dict],
    find_walk_dir_fn: Callable[[str], Path | None],
    get_walk_analysis_data_fn: Callable,
    sgs: list[dict],
    markers: list[dict],
    fit_time_bounds_fn: Callable = _fit_time_bounds,
    refresh_walk_analytics_fn: Callable = refresh_walk_analytics_if_needed,
) -> list[dict]:
    """Write CareLink raw SG and marker arrays into overlapping walk directories."""
    walks_updated: list[dict] = []
    for walk_dir in walk_dirs:
        meta = load_walk_meta_fn(walk_dir)
        start_time_iso = meta.get("start_time")
        if not start_time_iso:
            continue
        try:
            walk_start = datetime.fromisoformat(start_time_iso)
        except ValueError:
            continue

        fit_files = list(walk_dir.glob("activity_*.fit"))
        if not fit_files:
            walk_end = walk_start + timedelta(hours=1)
        else:
            fit_path = fit_files[0]
            fit_start, fit_end = fit_time_bounds_fn(fit_path.read_bytes())
            walk_start = fit_start if fit_start is not None else walk_start
            walk_end = fit_end if fit_end is not None else (walk_start + timedelta(hours=1))

        pad_start = walk_start - timedelta(minutes=30)
        pad_end = walk_end + timedelta(minutes=60)

        walk_sgs = []
        for sg in sgs:
            ts_str = sg.get("timestamp")
            if not ts_str:
                continue
            try:
                sg_ts = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
            except ValueError:
                continue
            if pad_start <= sg_ts <= pad_end:
                walk_sgs.append((sg_ts, sg))

        if not walk_sgs:
            continue

        walk_markers = []
        for marker in markers:
            ts_str = marker.get("timestamp")
            if not ts_str:
                continue
            try:
                m_ts = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
            except ValueError:
                continue
            if pad_start <= m_ts <= pad_end:
                walk_markers.append((m_ts, marker))

        csv_rows = []
        for idx, (sg_ts, sg) in enumerate(walk_sgs):
            val_mgdl = sg.get("sg")
            if val_mgdl is None or val_mgdl <= 0:
                continue
            val_mmol = round(val_mgdl * 0.0555, 2)
            date_str = sg_ts.strftime("%Y/%m/%d")
            time_str = sg_ts.strftime("%H:%M:%S")
            csv_rows.append({
                "Index": idx + 1,
                "Date": date_str,
                "Time": time_str,
                "Sensor Glucose (mmol/L)": val_mmol,
                "Basal Rate (U/h)": "",
                "Bolus Volume Delivered (U)": "",
                "Suspend": "",
                "Auto Mode": "",
            })

        for (m_ts, marker) in walk_markers:
            if marker.get("type") == "INSULIN":
                amount = marker.get("amount")
                if amount is not None and amount > 0:
                    date_str = m_ts.strftime("%Y/%m/%d")
                    time_str = m_ts.strftime("%H:%M:%S")
                    csv_rows.append({
                        "Index": len(csv_rows) + 1,
                        "Date": date_str,
                        "Time": time_str,
                        "Sensor Glucose (mmol/L)": "",
                        "Basal Rate (U/h)": "",
                        "Bolus Volume Delivered (U)": amount,
                        "Suspend": "",
                        "Auto Mode": "",
                    })

        def parse_row_ts(r):
            return datetime.strptime(f"{r['Date']} {r['Time']}", "%Y/%m/%d %H:%M:%S").replace(tzinfo=timezone.utc)

        csv_rows.sort(key=parse_row_ts)

        csv_path = walk_dir / "carelink_sync.csv"
        headers = [
            "Index",
            "Date",
            "Time",
            "Sensor Glucose (mmol/L)",
            "Basal Rate (U/h)",
            "Bolus Volume Delivered (U)",
            "Suspend",
            "Auto Mode",
        ]

        logger.info(f"Writing {len(csv_rows)} synchronized CareLink records to {csv_path} for Walk ID: {meta['id']}")
        with csv_path.open("w", encoding="utf-8-sig", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(headers)
            for idx, r in enumerate(csv_rows):
                writer.writerow([
                    idx + 1,
                    r["Date"],
                    r["Time"],
                    r["Sensor Glucose (mmol/L)"],
                    r["Basal Rate (U/h)"],
                    r["Bolus Volume Delivered (U)"],
                    r["Suspend"],
                    r["Auto Mode"],
                ])

        meta["carelink_reused_from"] = None
        meta["carelink_start_time"] = walk_start.isoformat()
        meta["carelink_end_time"] = walk_end.isoformat()
        (walk_dir / "meta.json").write_text(json.dumps(meta), encoding="utf-8")

        logger.info(f"Refreshing analytics overlay for synced Walk ID: {meta['id']}")
        refresh_walk_analytics_fn(
            meta["id"],
            force=True,
            find_walk_dir=find_walk_dir_fn,
            get_walk_analysis_data=get_walk_analysis_data_fn,
        )
        walks_updated.append({"id": meta["id"], "name": meta.get("name"), "date": meta.get("date")})

    return walks_updated


def auto_import_garmin_workouts_for_dates(
    client,
    user_sub: str,
    dates: list[str],
    data_root: Path,
    import_single_activity_fn: Callable,
    iter_walk_dirs_fn: Callable[[Path], Iterable[Path]],
    load_walk_meta_fn: Callable[[Path], dict],
    refresh_walk_analytics_fn: Callable = refresh_walk_analytics_if_needed,
    find_walk_dir_fn: Callable | None = None,
    get_walk_analysis_data_fn: Callable | None = None,
    fit_time_bounds_fn: Callable = _fit_time_bounds,
    get_glycemic_events_fn: Callable = get_glycemic_events_for_window,
) -> list[dict]:
    """Query Garmin for walking and hiking workouts across specified historical dates,
    import any un-imported activities, and attach aligning continuous glucose data.
    """
    if not dates:
        return []

    target_dates = set(dates)
    sorted_dates = sorted(target_dates)

    activities: list[dict] = []
    if hasattr(client, "get_activities_by_date"):
        try:
            logger.info(
                f"Querying Garmin activities by date range: {sorted_dates[0]} to {sorted_dates[-1]}",
                extra={"user_sub": user_sub},
            )
            activities = client.get_activities_by_date(sorted_dates[0], sorted_dates[-1])
        except Exception as exc:
            err_lower = str(exc).lower()
            if any(w in err_lower for w in ("401", "unauthorized", "expired", "invalid session", "reconnect", "429", "too many requests", "rate limit")):
                raise
            logger.warning(f"Garmin get_activities_by_date failed: {exc}", extra={"user_sub": user_sub})
            activities = []

    if not activities and hasattr(client, "get_activities"):
        try:
            logger.info("Querying recent Garmin activities list (fallback)", extra={"user_sub": user_sub})
            activities = client.get_activities(0, 50)
        except Exception as exc:
            err_lower = str(exc).lower()
            if any(w in err_lower for w in ("401", "unauthorized", "expired", "invalid session", "reconnect", "429", "too many requests", "rate limit")):
                raise
            logger.warning(f"Garmin get_activities failed: {exc}", extra={"user_sub": user_sub})
            activities = []

    imported_walks: list[dict] = []
    for act in activities:
        if not is_supported_garmin_activity(act):
            continue

        activity_id = str(act.get("activityId") or "")
        if not activity_id:
            continue

        start_time_local = str(act.get("startTimeLocal") or "")
        start_time_gmt = str(act.get("startTimeGMT") or "")
        act_date = start_time_local.split(" ")[0] if start_time_local else (start_time_gmt.split("T")[0] if start_time_gmt else "")
        if not act_date or act_date not in target_dates:
            continue

        # Check existing walks for duplicate
        matching_walk_dir = None
        for walk_dir in iter_walk_dirs_fn(data_root):
            meta = load_walk_meta_fn(walk_dir)
            if str(meta.get("garmin_activity_id")) == activity_id or (start_time_gmt and meta.get("start_time") == start_time_gmt):
                matching_walk_dir = walk_dir
                break

        if matching_walk_dir is not None:
            # If already imported but has no CGM CSV, attempt attachment
            if not list(matching_walk_dir.glob("*.csv")):
                attached = attach_aligning_cgm_to_walk(
                    walk_dir=matching_walk_dir,
                    user_sub=user_sub,
                    get_glycemic_events_fn=get_glycemic_events_fn,
                    fit_time_bounds_fn=fit_time_bounds_fn,
                )
                if attached and find_walk_dir_fn and get_walk_analysis_data_fn:
                    meta = load_walk_meta_fn(matching_walk_dir)
                    refresh_walk_analytics_fn(
                        meta["id"],
                        force=True,
                        find_walk_dir=find_walk_dir_fn,
                        get_walk_analysis_data=get_walk_analysis_data_fn,
                    )
            logger.debug(f"Garmin activity {activity_id} already exists for user {user_sub}. Skipping duplicate import.")
            continue

        try:
            walk_info = import_single_activity_fn(
                client=client,
                activity_id=activity_id,
                act_data=act,
                data_root=data_root,
                user_sub=user_sub,
            )
            imported_walks.append(walk_info)
            logger.info(f"Auto-imported Garmin workout {activity_id} ({act.get('activityName')}) for {act_date}")
        except Exception as exc:
            logger.error(f"Failed to auto-import Garmin activity {activity_id}: {exc}", exc_info=True)
            continue

    return imported_walks
