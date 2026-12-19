import json
import hashlib
import math
import os
import re
import secrets
import shutil
import time
import uuid
from datetime import date as date_type, datetime, timedelta, timezone
from pathlib import Path
from typing import List, Optional

from fastapi import BackgroundTasks, Body, Depends, FastAPI, File, Form, HTTPException, Request, Response, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from fastapi.responses import JSONResponse
from google.auth.transport import requests as google_requests
from google.oauth2 import id_token

from analytics import (
    ANALYTICS_VERSION,
    build_activity_context_fingerprint,
    create_share_link,
    delete_walk_analytics,
    get_cached_analytics_row,
    get_latest_resting_hr,
    get_share_link,
    init_analytics_db,
    list_all_analytics_rows,
    list_walk_analytics as list_cached_walk_analytics,
    list_share_links_for_walk,
    persist_walk_analytics,
    refresh_walk_analytics_if_needed,
    revoke_share_link,
    get_user_settings,
    upsert_user_settings,
    delete_user_data,
    query_system_logs,
    get_logs_summary,
    clear_system_logs,
    migrate_walk_ids_to_uuids,
    WalkiesDBLogHandler,
    log_system_event,
    list_share_links_for_target,
    get_or_compute_daily_analytics,
    get_or_compute_daily_range_analytics,
    upsert_activity_epochs,
    upsert_daily_wellness_summary,
    upsert_glycemic_events,
    get_glycemic_events_for_window,
    get_provider_coverage,
    upsert_provider_coverage,
    get_missing_coverage_dates,
)
from telemetry.garmin_epochs import (
    _is_garmin_rate_limit_error,
    fetch_garmin_epochs_for_dates,
    fetch_garmin_epochs_with_coverage,
    is_garmin_auth_error,
    resolve_sync_date_range,
)
from telemetry.carelink_normalizer import (
    normalize_carelink_api_payload,
)
from telemetry.dexcom_client import (
    DexcomShareClient,
)
from telemetry.tandem_parser import (
    detect_and_parse_telemetry_csv,
)
from telemetry.activity_types import (
    CANONICAL_MODALITIES,
    is_supported_garmin_activity,
)
from telemetry.walk_parsers import (
    _carelink_time_bounds,
    _fit_activity_metadata,
    _fit_file_identity,
    _fit_start_date,
    _fit_start_datetime as _fit_start_datetime,
    _fit_time_bounds,
    _parse_carelink_datetime,
)
from telemetry.sync_service import (
    GarminAuthState,
    active_auth_attempts,
    InFlightFetchGuard,
    is_garmin_fetch_in_progress,
    acquire_garmin_fetch_lock,
    attach_aligning_cgm_to_walk,
    auto_import_garmin_workouts_for_dates,
    get_user_walk_windows_and_summaries,
    import_single_garmin_activity,
    sync_carelink_raw_to_overlapping_walks,
    sync_glycemic_events_to_overlapping_walks,
)
from analytics.models.weather_routes import (
    _build_route_groups,
)
from analytics.models.walk_exercise import (
    _exercise_risk_profile as _exercise_risk_profile,
    _extended_recovery_phases as _extended_recovery_phases,
    _sensor_gap_detection as _sensor_gap_detection,
    build_walk_analysis_payload,
    compute_stress_summary_for_walk_dir,
)

import logging
import queue
import sys
import threading

# Configure standard application logger
LOG_LEVEL_NAME = os.getenv("LOG_LEVEL", "INFO").upper()
LOG_LEVEL = getattr(logging, LOG_LEVEL_NAME, logging.INFO)

logging.basicConfig(
    level=LOG_LEVEL,
    format="[%(asctime)s] [%(levelname)s] [%(name)s] [%(filename)s:%(lineno)d] %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout)
    ]
)

logger = logging.getLogger("walkies")
logger.setLevel(LOG_LEVEL)
db_log_handler = WalkiesDBLogHandler()
db_log_handler.setLevel(LOG_LEVEL)
logger.addHandler(db_log_handler)


app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:5173"],
    allow_methods=["*"],
    allow_headers=["*"],
)

DATA_DIR = Path(__file__).parent / "data"
DATA_DIR.mkdir(exist_ok=True)

GOOGLE_CLIENT_ID = os.getenv("GOOGLE_CLIENT_ID", "").strip()
DEV_BYPASS_AUTH = os.getenv("WALKIES_DEV_BYPASS_AUTH", "").strip() == "1"
AUTH_SCHEME = HTTPBearer(auto_error=False)

FIT_EPOCH = datetime(1989, 12, 31, tzinfo=timezone.utc)
BG_CONTEXT_WINDOW = timedelta(minutes=30)
init_analytics_db()
try:
    migrate_walk_ids_to_uuids(DATA_DIR)
except Exception as _e:
    logger.warning(f"Initial walk UUID migration encountered error: {_e}")



def _safe_user_token(user_sub: str) -> str:
    return re.sub(r'[^a-zA-Z0-9_-]+', '-', user_sub).strip('-') or 'user'


def _user_data_dir(user_sub: str) -> Path:
    user_dir = DATA_DIR / _safe_user_token(user_sub)
    user_dir.mkdir(exist_ok=True)
    return user_dir


def _auth_error(detail: str = "Authentication required") -> HTTPException:
    return HTTPException(status_code=401, detail=detail)


def _is_admin_user(user: dict) -> bool:
    if "is_admin" in user:
        return bool(user["is_admin"])
    if DEV_BYPASS_AUTH and os.getenv("WALKIES_DEV_ADMIN", "0").lower() in ("1", "true", "yes"):
        return True
    settings = get_user_settings(user.get("sub", ""))
    return bool(settings.get("is_admin")) if settings else False


def _require_user(credentials: HTTPAuthorizationCredentials = Depends(AUTH_SCHEME)) -> dict:
    if DEV_BYPASS_AUTH:
        is_dev_admin = os.getenv("WALKIES_DEV_ADMIN", "0").lower() in ("1", "true", "yes")
        return {
            "sub": "dev-user",
            "email": "dev-user@local",
            "name": "Dev User",
            "is_admin": is_dev_admin,
        }

    if credentials is None or credentials.scheme.lower() != "bearer" or not credentials.credentials:
        raise _auth_error()

    if not GOOGLE_CLIENT_ID:
        raise HTTPException(status_code=500, detail="GOOGLE_CLIENT_ID is not configured")

    try:
        info = id_token.verify_oauth2_token(
            credentials.credentials,
            google_requests.Request(),
            GOOGLE_CLIENT_ID,
        )
    except Exception:
        raise _auth_error("Invalid Google token")

    user_sub = str(info.get("sub") or "").strip()
    if not user_sub:
        raise _auth_error("Token missing subject")

    existing_settings = get_user_settings(user_sub)
    is_admin = bool(existing_settings.get("is_admin", False)) if existing_settings else False

    return {
        "sub": user_sub,
        "email": info.get("email"),
        "name": info.get("name"),
        "is_admin": is_admin,
    }


def _parse_date(date_str: str) -> str:
    try:
        date_type.fromisoformat(date_str)
        return date_str
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid date format, expected YYYY-MM-DD")


def _slugify(text: str) -> str:
    slug = re.sub(r'[^a-z0-9]+', '-', text.lower()).strip('-')
    return slug or 'walk'


def _walk_date_for_dir(walk_dir: Path, data_root: Path = DATA_DIR) -> str:
    return walk_dir.parent.name if walk_dir.parent != data_root else walk_dir.name


def _iter_walk_dirs(data_root: Path = DATA_DIR) -> list[Path]:
    walk_dirs: list[Path] = []
    if not data_root.exists():
        return walk_dirs

    for date_dir in sorted(data_root.iterdir(), reverse=True):
        if not date_dir.is_dir():
            continue
        child_dirs = sorted((child for child in date_dir.iterdir() if child.is_dir()), reverse=True)
        has_files = any(child.is_file() for child in date_dir.iterdir())
        if has_files:
            walk_dirs.append(date_dir)
        walk_dirs.extend(child_dirs)
    return walk_dirs


def _find_walk_dir(walk_id: str, data_root: Path = DATA_DIR) -> Path | None:
    for walk_dir in _iter_walk_dirs(data_root):
        if walk_dir.name == walk_id:
            return walk_dir
        meta_file = walk_dir / "meta.json"
        if meta_file.exists():
            try:
                meta = json.loads(meta_file.read_text(encoding="utf-8"))
                if meta.get("id") == walk_id or meta.get("legacy_id") == walk_id:
                    return walk_dir
            except Exception:
                pass
    return None


def _backfill_walk_meta(walk_dir: Path, meta: dict) -> dict:
    meta_file = walk_dir / "meta.json"
    updated_meta = dict(meta)
    changed = False

    if not updated_meta.get("fit_identity"):
        fit_files = sorted(walk_dir.glob('*.fit'))
        if fit_files:
            fit_identity = _fit_file_identity(fit_files[0].read_bytes())
            if fit_identity is not None:
                updated_meta["fit_identity"] = fit_identity
                changed = True

    if not updated_meta.get("carelink_start_time") or not updated_meta.get("carelink_end_time"):
        csv_files = sorted(walk_dir.glob('*.csv'))
        if csv_files:
            carelink_start_dt, carelink_end_dt = _carelink_time_bounds(csv_files[0])
            if carelink_start_dt is not None and carelink_end_dt is not None:
                updated_meta["carelink_start_time"] = carelink_start_dt.isoformat()
                updated_meta["carelink_end_time"] = carelink_end_dt.isoformat()
                changed = True

    if changed:
        meta_file.write_text(json.dumps(updated_meta), encoding="utf-8")
    return updated_meta


def _load_walk_meta(walk_dir: Path) -> dict:
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", walk_dir.parent.name or ""):
        data_root = walk_dir.parent.parent
    else:
        data_root = walk_dir.parent
    date = _walk_date_for_dir(walk_dir, data_root)
    meta_file = walk_dir / "meta.json"
    meta: dict = {}
    if meta_file.exists():
        try:
            meta = json.loads(meta_file.read_text(encoding="utf-8"))
        except Exception:
            meta = {}
    meta = _backfill_walk_meta(walk_dir, meta)
    files = sorted(f.name for f in walk_dir.iterdir() if f.is_file() and f.name != "meta.json")
    walk_id = meta.get("id") or walk_dir.name
    sport_type = meta.get("sport_type") or "walking"
    sub_sport = meta.get("sub_sport")
    modality_auto = meta.get("modality_auto") or meta.get("modality") or "aerobic"
    modality_override = meta.get("modality_override")
    if modality_override:
        modality = modality_override
        modality_source = "override"
    elif meta.get("modality"):
        modality = meta.get("modality")
        modality_source = meta.get("modality_source") or "auto"
    else:
        modality = "aerobic"
        modality_source = "default"
    return {
        "id": walk_id,
        "legacy_id": meta.get("legacy_id"),
        "date": meta.get("date", date),
        "name": meta.get("name", ""),
        "rating": meta.get("rating", 3),
        "start_time": meta.get("start_time"),
        "end_time": meta.get("end_time"),
        "sport_type": sport_type,
        "sub_sport": sub_sport,
        "modality": modality,
        "modality_auto": modality_auto,
        "modality_override": modality_override,
        "modality_source": modality_source,
        "is_indoor": bool(meta.get("is_indoor", False)),
        "fit_identity": meta.get("fit_identity"),
        "carelink_start_time": meta.get("carelink_start_time"),
        "carelink_end_time": meta.get("carelink_end_time"),
        "garmin_activity_id": meta.get("garmin_activity_id"),
        "files": files,
    }


_load_activity_meta = _load_walk_meta


def _make_walk_id(date: str | None = None, fit_start_dt: datetime | None = None, name: str | None = None, date_dir: Path | None = None, user_sub: str | None = None) -> str:
    return str(uuid.uuid4())


def _find_reusable_carelink_csv(
    activity_start_dt: datetime | None,
    activity_end_dt: datetime | None,
    data_root: Path = DATA_DIR,
) -> tuple[Path, dict] | None:
    if activity_start_dt is None or activity_end_dt is None:
        return None

    for walk_dir in _iter_walk_dirs(data_root):
        meta = _load_walk_meta(walk_dir)
        coverage_start = _parse_carelink_datetime(meta.get('carelink_start_time'))
        coverage_end = _parse_carelink_datetime(meta.get('carelink_end_time'))
        if coverage_start is None or coverage_end is None:
            continue
        if coverage_start <= activity_start_dt and activity_end_dt <= coverage_end:
            csv_files = sorted(walk_dir.glob('*.csv'))
            if csv_files:
                return csv_files[0], meta

    return None


def _stress_summary_for_walk_dir(walk_dir: Path) -> dict | None:
    return compute_stress_summary_for_walk_dir(walk_dir, _load_walk_meta)


def _fmt(value: float | None, digits: int = 2, suffix: str = '') -> str:
    if value is None or (isinstance(value, float) and (math.isnan(value) or math.isinf(value))):
        return 'n/a'
    return f'{value:.{digits}f}{suffix}'


def _etag_for_payload(payload: dict) -> str:
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _cache_headers(*, public: bool) -> dict[str, str]:
    if public:
        return {
            "Cache-Control": "public, max-age=300, s-maxage=3600, stale-while-revalidate=86400",
        }
    return {
        "Cache-Control": "private, max-age=0, must-revalidate",
    }


def _json_with_cache(payload: dict, request: Request, *, public: bool) -> Response:
    etag = _etag_for_payload(payload)
    request_etag = request.headers.get("if-none-match", "").strip().strip('"')
    headers = {
        **_cache_headers(public=public),
        "ETag": f'"{etag}"',
    }
    if request_etag and request_etag == etag:
        return Response(status_code=304, headers=headers)
    return JSONResponse(content=payload, headers=headers)


@app.post("/api/activities/parse-fit-date")
@app.post("/api/walks/parse-fit-date")
async def parse_fit_date(file: UploadFile = File(...), user: dict = Depends(_require_user)):
    _ = user
    if not file.filename:
        raise HTTPException(status_code=400, detail="Filename missing")

    # Sanitize filename and validate .fit extension
    safe_filename = Path(file.filename.replace('\\', '/')).name
    if not safe_filename or safe_filename in ('.', '..'):
        raise HTTPException(status_code=400, detail="Invalid filename")
    if not safe_filename.lower().endswith('.fit'):
        raise HTTPException(status_code=400, detail="Only .fit files are supported")

    data = await file.read()

    # Enforce 10MB size limit
    if len(data) > 10 * 1024 * 1024:
        raise HTTPException(status_code=413, detail="File exceeds maximum allowed size of 10MB")

    date_str = _fit_start_date(data)
    if not date_str:
        raise HTTPException(status_code=422, detail="Could not extract date from FIT file")
    fit_meta = _fit_activity_metadata(data)
    return {
        "date": date_str,
        "sport_type": fit_meta.get("sport_type"),
        "sub_sport": fit_meta.get("sub_sport"),
        "modality": fit_meta.get("modality"),
        "is_indoor": bool(fit_meta.get("is_indoor", False)),
    }


def _prefetch_analytics_background(walk_ids: list[str], data_root: Path) -> None:
    for walk_id in walk_ids:
        try:
            refresh_walk_analytics_if_needed(
                walk_id,
                find_walk_dir=lambda wid: _find_walk_dir(wid, data_root),
                get_walk_analysis_data=lambda wid, persist_analytics=False: _get_walk_analysis_data(
                    wid,
                    persist_analytics=persist_analytics,
                    data_root=data_root,
                ),
            )
        except Exception:
            pass


@app.get("/api/activities")
@app.get("/api/walks")
def list_walks(
    background_tasks: BackgroundTasks,
    sport_type: Optional[str] = None,
    modality: Optional[str] = None,
    user: dict = Depends(_require_user),
):
    data_root = _user_data_dir(user['sub'])
    sport_filter = (
        {s.strip().lower() for s in sport_type.split(",") if s.strip()}
        if sport_type
        else None
    )
    modality_filter = modality.strip().lower() if modality and modality.strip() else None

    walks = []
    uncached_ids: list[str] = []
    for walk_dir in _iter_walk_dirs(data_root):
        meta = _load_walk_meta(walk_dir)
        cached = get_cached_analytics_row(meta["id"])
        needs_prefetch = (
            cached is None or cached["analytics_version"] != ANALYTICS_VERSION
        ) and any(walk_dir.glob("*.fit"))
        if needs_prefetch:
            uncached_ids.append(meta["id"])
        if cached and cached.get("analytics_version") == ANALYTICS_VERSION:
            cached_metrics = cached.get("metrics") or {}
            meta["metrics"] = {
                "distance_km": cached.get("distance_km"),
                "duration_h": cached.get("duration_h"),
                "avg_hr": cached.get("avg_hr"),
                "bg_delta": cached.get("bg_delta"),
                "tir_pct": cached.get("tir_pct"),
                "avg_power_w": cached_metrics.get("avg_power_w"),
                "avg_cadence": cached_metrics.get("avg_cadence"),
                "avg_pace_min_km": cached_metrics.get("avg_pace_min_km"),
            }
            if meta.get("modality_source") == "default" and cached.get("sport_type"):
                meta["sport_type"] = cached.get("sport_type")
                meta["sub_sport"] = cached.get("sub_sport")
                meta["modality"] = cached.get("modality") or meta["modality"]
                meta["is_indoor"] = bool(cached.get("is_indoor", False))
        else:
            meta["metrics"] = None
        meta["has_cgm"] = any(walk_dir.glob("*.csv"))

        if sport_filter and (meta.get("sport_type") or "walking").lower() not in sport_filter:
            continue
        if modality_filter and (meta.get("modality") or "aerobic").lower() != modality_filter:
            continue
        walks.append(meta)
    if uncached_ids:
            background_tasks.add_task(_prefetch_analytics_background, uncached_ids, data_root)
    walks.sort(key=lambda walk: (walk.get("start_time") or "", walk["date"], walk["id"]), reverse=True)
    return walks


@app.post("/api/activities/upload")
@app.post("/api/walks/upload")
async def upload_files(
    date: str = Form(...),
    name: Optional[str] = Form(""),
    files: List[UploadFile] = File(...),
    user: dict = Depends(_require_user),
):
    date = _parse_date(date)
    data_root = _user_data_dir(user['sub'])
    date_dir = data_root / date
    date_dir.mkdir(exist_ok=True)

    prepared_files: list[tuple[str, bytes]] = []
    fit_start_dt: datetime | None = None
    fit_end_dt: datetime | None = None
    fit_identity: str | None = None
    fit_activity_meta: dict | None = None
    has_uploaded_carelink_csv = False

    MAX_FILE_SIZE = 10 * 1024 * 1024  # 10 MB

    for file in files:
        if not file.filename:
            continue

        # 1. Sanitize filename to prevent directory traversal
        safe_filename = Path(file.filename.replace('\\', '/')).name
        if not safe_filename or safe_filename in ('.', '..'):
            raise HTTPException(status_code=400, detail="Invalid filename")

        # 2. Validate file extension allow-list
        ext = Path(safe_filename).suffix.lower()
        if ext not in ('.fit', '.csv', '.gpx'):
            raise HTTPException(
                status_code=400,
                detail=f"Unsupported file type '{ext}' for file '{safe_filename}'. Only .fit, .csv, and .gpx files are allowed."
            )

        data = await file.read()

        # 3. Enforce maximum file size limit
        if len(data) > MAX_FILE_SIZE:
            raise HTTPException(
                status_code=413,
                detail=f"File '{safe_filename}' exceeds the maximum allowed size of 10MB"
            )

        prepared_files.append((safe_filename, data))

        if fit_start_dt is None and safe_filename.lower().endswith('.fit'):
            fit_start_dt, fit_end_dt = _fit_time_bounds(data)
        if fit_activity_meta is None and safe_filename.lower().endswith('.fit'):
            fit_activity_meta = _fit_activity_metadata(data)
        if fit_identity is None and safe_filename.lower().endswith('.fit'):
            fit_identity = _fit_file_identity(data)
        if safe_filename.lower().endswith('.csv'):
            has_uploaded_carelink_csv = True

    if fit_identity is not None:
        for existing_walk_dir in _iter_walk_dirs(data_root):
            existing_meta = _load_walk_meta(existing_walk_dir)
            existing_fit_identity = existing_meta.get("fit_identity")
            if existing_fit_identity is None:
                existing_fit_files = sorted(existing_walk_dir.glob('*.fit'))
                if existing_fit_files:
                    existing_fit_identity = _fit_file_identity(existing_fit_files[0].read_bytes())
            if existing_fit_identity == fit_identity:
                existing_label = existing_meta.get("name") or existing_meta["date"]
                raise HTTPException(
                    status_code=409,
                    detail=f"That FIT activity is already loaded as {existing_label} ({existing_meta['id']})",
                )

    reused_carelink: tuple[Path, dict] | None = None
    has_db_cgm = False
    if not has_uploaded_carelink_csv:
        reused_carelink = _find_reusable_carelink_csv(fit_start_dt, fit_end_dt, data_root=data_root)
        if reused_carelink is None:
            # Check if aligning CGM events exist in the database before rejecting
            if fit_start_dt is not None and fit_end_dt is not None:
                try:
                    pad_s = fit_start_dt - timedelta(minutes=30)
                    pad_e = fit_end_dt + timedelta(minutes=60)
                    start_d = (pad_s.date() - timedelta(days=1)).strftime("%Y-%m-%d")
                    end_d = (pad_e.date() + timedelta(days=1)).strftime("%Y-%m-%d")
                    candidate_events = get_glycemic_events_for_window(user['sub'], start_d, end_d)
                    for ev in candidate_events:
                        if ev.get("event_type") == "cgm" and ev.get("bg_mmol") is not None:
                            ts_str = str(ev.get("timestamp_utc", "")).replace("Z", "+00:00")
                            try:
                                dt = datetime.fromisoformat(ts_str)
                                if dt.tzinfo is None:
                                    dt = dt.replace(tzinfo=timezone.utc)
                                if pad_s <= dt <= pad_e:
                                    has_db_cgm = True
                                    break
                            except Exception:
                                continue
                except Exception:
                    has_db_cgm = False

            if not has_db_cgm:
                raise HTTPException(
                    status_code=400,
                    detail="No Carelink CSV uploaded, and no existing loaded CSV covers this walk's activity window",
                )

    walk_name = (name or "").strip()
    walk_id = _make_walk_id(date, fit_start_dt, walk_name, date_dir, user_sub=user['sub'])
    walk_dir = date_dir / walk_id
    walk_dir.mkdir(exist_ok=False)

    fit_meta_obj = fit_activity_meta or {}
    meta = {
        "id": walk_id,
        "date": date,
        "name": walk_name,
        "start_time": fit_start_dt.isoformat() if fit_start_dt is not None else None,
        "end_time": fit_end_dt.isoformat() if fit_end_dt is not None else None,
        "sport_type": fit_meta_obj.get("sport_type") or "walking",
        "sub_sport": fit_meta_obj.get("sub_sport"),
        "modality": fit_meta_obj.get("modality") or "aerobic",
        "modality_auto": fit_meta_obj.get("modality_auto") or fit_meta_obj.get("modality") or "aerobic",
        "modality_override": None,
        "modality_source": "auto" if fit_activity_meta is not None else "default",
        "is_indoor": bool(fit_meta_obj.get("is_indoor", False)),
        "fit_identity": fit_identity,
    }
    if reused_carelink is not None:
        reused_csv_path, reused_meta = reused_carelink
        meta["carelink_reused_from"] = reused_meta["id"]
        meta["carelink_start_time"] = reused_meta.get("carelink_start_time")
        meta["carelink_end_time"] = reused_meta.get("carelink_end_time")
    (walk_dir / "meta.json").write_text(json.dumps(meta), encoding="utf-8")

    saved = []
    reused = []
    for filename, data in prepared_files:
        dest = walk_dir / filename
        dest.write_bytes(data)
        saved.append(filename)

    if reused_carelink is not None:
        reused_csv_path, _ = reused_carelink
        dest = walk_dir / reused_csv_path.name
        dest.write_bytes(reused_csv_path.read_bytes())
        reused.append(reused_csv_path.name)
    elif has_db_cgm:
        attached = attach_aligning_cgm_to_walk(
            walk_dir=walk_dir,
            user_sub=user['sub'],
            fit_start_dt=fit_start_dt,
            fit_end_dt=fit_end_dt,
            get_glycemic_events_fn=get_glycemic_events_for_window,
            fit_time_bounds_fn=_fit_time_bounds,
        )
        if attached:
            reused.append("cgm_sync.csv")

    return {
        "id": walk_id,
        "date": date,
        "sport_type": meta["sport_type"],
        "sub_sport": meta["sub_sport"],
        "modality": meta["modality"],
        "is_indoor": meta["is_indoor"],
        "uploaded": saved,
        "reused": reused,
    }


@app.delete("/api/activities/{walk_id}")
@app.delete("/api/walks/{walk_id}")
def delete_walk(walk_id: str, user: dict = Depends(_require_user)):
    data_root = _user_data_dir(user['sub'])
    walk_dir = _find_walk_dir(walk_id, data_root)
    if walk_dir is None or not walk_dir.exists():
        raise HTTPException(status_code=404, detail="Walk not found")
    shutil.rmtree(walk_dir)
    delete_walk_analytics(walk_id)
    parent_dir = walk_dir.parent
    if parent_dir != DATA_DIR and parent_dir.exists() and not any(parent_dir.iterdir()):
        parent_dir.rmdir()
    return {"deleted": walk_id}


def _same_day_activities_for_date(data_root: Path, target_date: str) -> list[dict]:
    items: list[dict] = []
    for d in _iter_walk_dirs(data_root):
        m = _load_walk_meta(d)
        if m.get("date") != target_date:
            continue
        cached = get_cached_analytics_row(m["id"])
        cached_metrics = (cached or {}).get("metrics") or {}
        end_time = m.get("end_time")
        start_time = m.get("start_time")
        if not end_time and start_time:
            fit_files = sorted(d.glob("*.fit"))
            if fit_files:
                try:
                    _st, _et = _fit_time_bounds(fit_files[0].read_bytes())
                    if _et is not None:
                        end_time = _et.isoformat()
                except Exception:
                    pass
        items.append({
            "id": m["id"],
            "name": m.get("name"),
            "start_time": start_time,
            "end_time": end_time,
            "duration_h": cached_metrics.get("duration_h"),
            "sport_type": m.get("sport_type") or "walking",
            "modality": m.get("modality") or "aerobic",
            "bg_delta": cached_metrics.get("bg_delta"),
        })
    return items


def _get_walk_analysis_data(
    walk_id: str,
    persist_analytics: bool = False,
    data_root: Path = DATA_DIR,
) -> tuple[str, str | None, dict, dict]:
    walk_dir = _find_walk_dir(walk_id, data_root)
    if walk_dir is None or not walk_dir.exists() or not walk_dir.is_dir():
        raise HTTPException(status_code=404, detail='Walk not found')

    user_sub = data_root.name
    if not list(walk_dir.glob("*.csv")):
        try:
            attached = attach_aligning_cgm_to_walk(
                walk_dir=walk_dir,
                user_sub=user_sub,
                get_glycemic_events_fn=get_glycemic_events_for_window,
                fit_time_bounds_fn=_fit_time_bounds,
            )
            if attached:
                logger.info(f"Attached aligning CGM data from database to walk {walk_id}")
        except Exception as exc:
            logger.debug(f"Could not auto-attach CGM data to walk {walk_id}: {exc}")

    walk_meta = _load_walk_meta(walk_dir)
    user_settings = get_user_settings(user_sub) or {}
    wellness_rhr = get_latest_resting_hr(user_sub, on_or_before_date=walk_meta.get("date"))
    same_day_acts = _same_day_activities_for_date(data_root, walk_meta.get("date") or "")
    context_fingerprint = build_activity_context_fingerprint(
        user_settings=user_settings,
        wellness_resting_hr=wellness_rhr,
        sibling_activities=same_day_acts,
    )

    date, walk_name, payload, metrics, route_fingerprint, route_series = build_walk_analysis_payload(
        walk_dir=walk_dir,
        walk_meta=walk_meta,
        other_walk_dirs=_iter_walk_dirs(data_root),
        load_walk_meta_fn=_load_walk_meta,
        user_settings=user_settings,
        wellness_resting_hr=wellness_rhr,
        same_day_activities=same_day_acts,
    )
    if persist_analytics:
        persist_walk_analytics(
            walk_dir,
            walk_meta,
            payload,
            metrics,
            route_fingerprint=route_fingerprint,
            route_series=route_series,
            context_fingerprint=context_fingerprint,
        )
    return date, walk_name, payload, metrics


@app.get('/api/analytics/walks')
def list_walk_analytics(user: dict = Depends(_require_user)):
    data_root = _user_data_dir(user['sub'])
    return list_cached_walk_analytics(
        iter_walk_dirs=lambda: _iter_walk_dirs(data_root),
        load_walk_meta=_load_walk_meta,
    )


@app.post('/api/analytics/{walk_id}/refresh')
def refresh_walk_analytics(walk_id: str, force: bool = False, user: dict = Depends(_require_user)):
    data_root = _user_data_dir(user['sub'])
    return refresh_walk_analytics_if_needed(
        walk_id,
        force=force,
        find_walk_dir=lambda wid: _find_walk_dir(wid, data_root),
        get_walk_analysis_data=lambda wid, persist_analytics=False: _get_walk_analysis_data(
            wid,
            persist_analytics=persist_analytics,
            data_root=data_root,
        ),
    )


@app.post('/api/analytics/backfill')
def backfill_walk_analytics(force: bool = False, user: dict = Depends(_require_user)):
    data_root = _user_data_dir(user['sub'])
    results: list[dict] = []
    for walk_dir in _iter_walk_dirs(data_root):
        results.append(
            refresh_walk_analytics_if_needed(
                walk_dir.name,
                force=force,
                find_walk_dir=lambda wid: _find_walk_dir(wid, data_root),
                get_walk_analysis_data=lambda wid, persist_analytics=False: _get_walk_analysis_data(
                    wid,
                    persist_analytics=persist_analytics,
                    data_root=data_root,
                ),
            )
        )
    return {
        'analytics_version': ANALYTICS_VERSION,
        'walk_count': len(results),
        'results': results,
    }


@app.get('/api/activities/{walk_id}/analysis-data')
@app.get('/api/walks/{walk_id}/analysis-data')
def walk_analysis_data(walk_id: str, request: Request, user: dict = Depends(_require_user)):
    data_root = _user_data_dir(user['sub'])
    date, walk_name, payload, metrics = _get_walk_analysis_data(walk_id, persist_analytics=True, data_root=data_root)
    walk_dir = _find_walk_dir(walk_id, data_root)
    files = sorted(f.name for f in walk_dir.iterdir() if f.is_file() and f.name != 'meta.json') if walk_dir else []
    meta = _load_walk_meta(walk_dir) if walk_dir else {}
    settings = get_user_settings(user['sub'])
    result = {
        'walk_id': walk_id,
        'activity_id': walk_id,
        'date': date,
        'name': walk_name,
        'rating': meta.get('rating', 3) if walk_dir else 3,
        'sport_type': payload.get('sport_type') or meta.get('sport_type', 'walking'),
        'sub_sport': payload.get('sub_sport') if 'sub_sport' in payload else meta.get('sub_sport'),
        'modality': payload.get('modality') or meta.get('modality', 'aerobic'),
        'modality_source': payload.get('modality_source') or meta.get('modality_source', 'default'),
        'is_indoor': bool(payload.get('is_indoor', meta.get('is_indoor', False))),
        'payload': payload,
        'metrics': metrics,
        'files': files,
        'user_settings': settings,
    }
    return _json_with_cache(result, request, public=False)


@app.get('/api/activities/{walk_id}/analysis')
@app.get('/api/walks/{walk_id}/analysis')
def walk_analysis(walk_id: str, request: Request, user: dict = Depends(_require_user)):
    data_root = _user_data_dir(user['sub'])
    date, walk_name, payload, metrics = _get_walk_analysis_data(walk_id, persist_analytics=True, data_root=data_root)
    walk_dir = _find_walk_dir(walk_id, data_root)
    meta = _load_walk_meta(walk_dir) if walk_dir else {}
    settings = get_user_settings(user['sub'])
    result = {
        'walk_id': walk_id,
        'activity_id': walk_id,
        'date': date,
        'name': walk_name,
        'rating': meta.get('rating', 3) if walk_dir else 3,
        'sport_type': payload.get('sport_type') or meta.get('sport_type', 'walking'),
        'sub_sport': payload.get('sub_sport') if 'sub_sport' in payload else meta.get('sub_sport'),
        'modality': payload.get('modality') or meta.get('modality', 'aerobic'),
        'modality_source': payload.get('modality_source') or meta.get('modality_source', 'default'),
        'is_indoor': bool(payload.get('is_indoor', meta.get('is_indoor', False))),
        'payload': payload,
        'metrics': metrics,
        'user_settings': settings,
    }
    return _json_with_cache(result, request, public=False)


@app.post('/api/activities/{walk_id}/share-links')
@app.post('/api/walks/{walk_id}/share-links')
def create_walk_share_link(walk_id: str, user: dict = Depends(_require_user)):
    data_root = _user_data_dir(user['sub'])
    walk_dir = _find_walk_dir(walk_id, data_root)
    if walk_dir is None:
        raise HTTPException(status_code=404, detail='Walk not found')

    token = secrets.token_urlsafe(18)
    created_at = datetime.now(timezone.utc).isoformat()
    create_share_link(token, user['sub'], walk_id, created_at)
    return {
        'token': token,
        'walk_id': walk_id,
        'created_at': created_at,
        'share_path': f'/api/share/{token}/analysis-data',
    }


@app.get('/api/activities/{walk_id}/share-links')
@app.get('/api/walks/{walk_id}/share-links')
def list_walk_share_links(walk_id: str, user: dict = Depends(_require_user)):
    data_root = _user_data_dir(user['sub'])
    walk_dir = _find_walk_dir(walk_id, data_root)
    if walk_dir is None:
        raise HTTPException(status_code=404, detail='Walk not found')
    rows = list_share_links_for_walk(user['sub'], walk_id)
    return {
        'walk_id': walk_id,
        'links': rows,
    }


def _get_user_walk_windows_and_summaries(user_sub: str, data_root: Path) -> tuple[list[dict], dict[str, list[dict]]]:
    _ = user_sub
    if not data_root.exists() or not data_root.is_dir():
        return [], {}
    return get_user_walk_windows_and_summaries(
        _iter_walk_dirs(data_root),
        _load_walk_meta,
        fit_time_bounds_fn=_fit_time_bounds,
    )


def _sanitize_shared_settings(settings: dict | None) -> dict:
    """Strip private emails/usernames from settings before returning on public share links."""
    if not settings:
        return {}
    sanitized = dict(settings)
    for k in ("user_sub", "garmin_email", "carelink_email", "dexcom_username"):
        sanitized.pop(k, None)
    return sanitized


@app.get('/api/daily/range')
def daily_range_analysis(
    request: Request,
    start_date: str | None = None,
    end_date: str | None = None,
    days: int = 7,
    force: bool = False,
    user: dict = Depends(_require_user),
):
    user_sub = user['sub']
    try:
        date_list = resolve_sync_date_range(
            start_date=start_date,
            end_date=end_date,
            default_days=min(max(1, days), 90),
            max_days=90,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    data_root = _user_data_dir(user_sub)
    _, linked_by_date = _get_user_walk_windows_and_summaries(user_sub, data_root)
    result = get_or_compute_daily_range_analytics(
        user_sub=user_sub,
        start_date=date_list[0],
        end_date=date_list[-1],
        force=force,
        linked_walks_by_date=linked_by_date,
    )
    settings = get_user_settings(user_sub) or {}
    garmin_connected = bool(settings.get("garmin_email"))
    garmin_session_status = _get_garmin_session_status(settings, data_root)
    garmin_expired = garmin_session_status == "expired"
    auto_fetch_enabled = bool(settings.get("auto_fetch_garmin", True))
    max_lookback = int(settings.get("max_auto_fetch_days", 30))
    missing_dates = (
        get_missing_coverage_dates(user_sub, date_list, provider="garmin", max_lookback_days=max_lookback)
        if garmin_connected and not garmin_expired
        else []
    )
    result["garmin_sync_status"] = {
        "connected": garmin_connected,
        "session_expired": garmin_expired,
        "session_status": garmin_session_status,
        "auto_fetch_enabled": auto_fetch_enabled,
        "status": "expired" if garmin_expired else ("missing" if missing_dates else "synced"),
        "missing_dates": missing_dates,
        "in_progress_dates": [d for d in date_list if is_garmin_fetch_in_progress(user_sub, d)],
    }
    return _json_with_cache(result, request, public=False)


@app.get('/api/daily/share-links')
def list_daily_share_links_endpoint(
    start_date: str | None = None,
    end_date: str | None = None,
    share_type: str | None = None,
    user: dict = Depends(_require_user),
):
    rows = list_share_links_for_target(
        owner_sub=user['sub'],
        start_date=start_date,
        end_date=end_date,
        share_type=share_type,
    )
    return {"links": rows}


@app.post('/api/daily/share-links')
def create_daily_share_link_endpoint(
    payload: dict = Body(...),
    user: dict = Depends(_require_user),
):
    share_type = payload.get("share_type", "daily")
    if share_type not in ("daily", "range"):
        raise HTTPException(status_code=400, detail="share_type must be 'daily' or 'range'")

    start_date = (payload.get("start_date") or payload.get("date") or "").strip()[:10]
    end_date = (payload.get("end_date") or start_date).strip()[:10]
    if not start_date:
        raise HTTPException(status_code=400, detail="start_date is required")

    try:
        s_dt = date_type.fromisoformat(start_date)
        e_dt = date_type.fromisoformat(end_date)
    except ValueError:
        raise HTTPException(status_code=400, detail="Dates must be in YYYY-MM-DD format")
    if e_dt < s_dt:
        raise HTTPException(status_code=400, detail="end_date must be >= start_date")

    expires_in_days = payload.get("expires_in_days")
    now_dt = datetime.now(timezone.utc)
    created_at = now_dt.isoformat()
    expires_at = None
    if expires_in_days is not None:
        try:
            expires_at = (now_dt + timedelta(days=int(expires_in_days))).isoformat()
        except (TypeError, ValueError):
            expires_at = None

    token = secrets.token_urlsafe(18)
    synthetic_target_id = f"{share_type}:{start_date}:{end_date}"
    create_share_link(
        token=token,
        owner_sub=user['sub'],
        walk_id=synthetic_target_id,
        created_at=created_at,
        expires_at=expires_at,
        share_type=share_type,
        target_start_date=start_date,
        target_end_date=end_date,
    )
    return {
        "token": token,
        "share_type": share_type,
        "start_date": start_date,
        "end_date": end_date,
        "created_at": created_at,
        "expires_at": expires_at,
        "share_path": f"/api/shared/{token}/analysis",
    }


@app.get('/api/daily/{date}/analysis')
def daily_analysis_endpoint(
    date: str,
    request: Request,
    force: bool = False,
    user: dict = Depends(_require_user),
):
    user_sub = user['sub']
    data_root = _user_data_dir(user_sub)
    _, linked_by_date = _get_user_walk_windows_and_summaries(user_sub, data_root)
    result = get_or_compute_daily_analytics(
        user_sub=user_sub,
        local_date=date,
        force=force,
        linked_walks=linked_by_date.get(date, []),
    )
    settings = get_user_settings(user_sub) or {}
    garmin_connected = bool(settings.get("garmin_email"))
    garmin_session_status = _get_garmin_session_status(settings, data_root)
    garmin_expired = garmin_session_status == "expired"
    auto_fetch_enabled = bool(settings.get("auto_fetch_garmin", True))
    max_lookback = int(settings.get("max_auto_fetch_days", 30))
    missing_dates = (
        get_missing_coverage_dates(user_sub, [date], provider="garmin", max_lookback_days=max_lookback)
        if garmin_connected and not garmin_expired
        else []
    )
    result["garmin_sync_status"] = {
        "connected": garmin_connected,
        "session_expired": garmin_expired,
        "session_status": garmin_session_status,
        "auto_fetch_enabled": auto_fetch_enabled,
        "status": "expired" if garmin_expired else ("missing" if missing_dates else "synced"),
        "missing_dates": missing_dates,
        "in_progress_dates": [d for d in [date] if is_garmin_fetch_in_progress(user_sub, d)],
    }
    return _json_with_cache(result, request, public=False)


@app.delete('/api/share-links/{token}')
def revoke_walk_share_link(token: str, user: dict = Depends(_require_user)):
    revoked = revoke_share_link(token, user['sub'], datetime.now(timezone.utc).isoformat())
    if not revoked:
        raise HTTPException(status_code=404, detail='Share link not found')
    return {'revoked': token}


@app.get('/api/share/{token}/analysis-data')
@app.get('/api/shared/{token}/analysis')
def shared_walk_analysis_data(token: str, request: Request):
    share = get_share_link(token)
    if share is None:
        raise HTTPException(status_code=404, detail='Share link not found')
    if share.get('revoked_at'):
        raise HTTPException(status_code=404, detail='Share link revoked')

    expires_at = share.get('expires_at')
    if expires_at:
        try:
            expiry_dt = datetime.fromisoformat(expires_at)
            if expiry_dt.tzinfo is None:
                expiry_dt = expiry_dt.replace(tzinfo=timezone.utc)
            if datetime.now(timezone.utc) > expiry_dt:
                raise HTTPException(status_code=404, detail='Share link expired')
        except ValueError:
            raise HTTPException(status_code=500, detail='Invalid share link expiry')

    owner_sub = share['owner_sub']
    share_type = share.get('share_type') or 'walk'
    data_root = _user_data_dir(owner_sub)
    settings = _sanitize_shared_settings(get_user_settings(owner_sub))

    if share_type == 'daily':
        target_date = share.get('target_start_date') or share['walk_id'].split(':')[-1]
        _, linked_by_date = _get_user_walk_windows_and_summaries(owner_sub, data_root)
        daily_payload = get_or_compute_daily_analytics(
            user_sub=owner_sub,
            local_date=target_date,
            linked_walks=linked_by_date.get(target_date, []),
        )
        result = {
            **daily_payload,
            'share_type': 'daily',
            'user_settings': settings,
            'shared': True,
        }
        return _json_with_cache(result, request, public=True)

    if share_type == 'range':
        start_d = share.get('target_start_date')
        end_d = share.get('target_end_date') or start_d
        _, linked_by_date = _get_user_walk_windows_and_summaries(owner_sub, data_root)
        range_payload = get_or_compute_daily_range_analytics(
            user_sub=owner_sub,
            start_date=start_d,
            end_date=end_d,
            linked_walks_by_date=linked_by_date,
        )
        result = {
            **range_payload,
            'share_type': 'range',
            'user_settings': settings,
            'shared': True,
        }
        return _json_with_cache(result, request, public=True)

    walk_id = share['walk_id']
    date, walk_name, payload, metrics = _get_walk_analysis_data(walk_id, persist_analytics=True, data_root=data_root)
    walk_dir = _find_walk_dir(walk_id, data_root)
    files = sorted(f.name for f in walk_dir.iterdir() if f.is_file() and f.name != 'meta.json') if walk_dir else []
    meta = _load_walk_meta(walk_dir) if walk_dir else {}
    result = {
        'share_type': 'walk',
        'walk_id': walk_id,
        'date': date,
        'name': walk_name,
        'rating': meta.get('rating', 3) if walk_dir else 3,
        'payload': payload,
        'metrics': metrics,
        'files': files,
        'user_settings': settings,
        'shared': True,
    }
    return _json_with_cache(result, request, public=True)


def _walk_summary_row(r: dict) -> dict:
    m = r.get('metrics') or {}
    return {
        'walk_id': r['walk_id'],
        'date': r['date'],
        'name': r['name'],
        'start_time': r['start_time'],
        'distance_km': r['distance_km'],
        'avg_hr': r['avg_hr'],
        'bg_delta': r['bg_delta'],
        'tir_pct': r['tir_pct'],
        'temp_avg_c': m.get('temp_avg_c'),
        'wind_avg_kph': m.get('wind_avg_kph'),
        'weather_stress_band': m.get('weather_stress_band'),
    }


@app.get('/api/analytics/routes')
def list_route_groups(user: dict = Depends(_require_user)):
    data_root = _user_data_dir(user['sub'])
    own_ids = {walk_dir.name for walk_dir in _iter_walk_dirs(data_root)}
    rows = [r for r in list_all_analytics_rows() if r.get('route_fingerprint') and r.get('walk_id') in own_ids]
    groups = _build_route_groups(rows)
    result = []
    for group_walks in groups:
        # group_id = oldest walk's walk_id; stable as long as that walk exists
        group_id = group_walks[0]['walk_id']
        fp = group_walks[0]['route_fingerprint']
        dists = [r['route_fingerprint']['distance_km'] for r in group_walks if r['route_fingerprint'].get('distance_km')]
        avg_dist = sum(dists) / len(dists) if dists else None
        result.append({
            'group_id': group_id,
            'walk_count': len(group_walks),
            'avg_distance_km': round(avg_dist, 2) if avg_dist else None,
            'simplified_track': fp.get('simplified_track'),
            'walks': [_walk_summary_row(r) for r in group_walks],
        })
    result.sort(key=lambda g: (-g['walk_count'], g.get('avg_distance_km') or 0))
    return result


@app.get('/api/analytics/routes/{group_id}/compare')
def route_compare(group_id: str, user: dict = Depends(_require_user)):
    data_root = _user_data_dir(user['sub'])
    own_ids = {walk_dir.name for walk_dir in _iter_walk_dirs(data_root)}
    rows = [r for r in list_all_analytics_rows() if r.get('route_fingerprint') and r.get('walk_id') in own_ids]
    groups = _build_route_groups(rows)
    group_walks = next((g for g in groups if g[0]['walk_id'] == group_id), None)
    if group_walks is None:
        raise HTTPException(status_code=404, detail='Route group not found')
    return {
        'group_id': group_id,
        'walks': [
            {
                **_walk_summary_row(r),
                'metrics': {
                    'distance_km': r['distance_km'],
                    'avg_hr': r['avg_hr'],
                    'bg_delta': r['bg_delta'],
                    'tir_pct': r['tir_pct'],
                    'temp_avg_c': (r.get('metrics') or {}).get('temp_avg_c'),
                    'wind_avg_kph': (r.get('metrics') or {}).get('wind_avg_kph'),
                    'weather_stress_band': (r.get('metrics') or {}).get('weather_stress_band'),
                },
                'route_series': r.get('route_series'),
                'track': (r.get('route_fingerprint') or {}).get('simplified_track'),
            }
            for r in group_walks
        ],
    }


@app.get('/api/user/settings')
@app.get('/api/settings')
def get_settings(user: dict = Depends(_require_user)):
    user_sub = user['sub']
    settings = get_user_settings(user_sub)
    if settings is None:
        default_settings = {
            "user_type": "non_diabetic",
            "insulin_type": "None",
            "pump_brand_model": None,
            "basal_rates": None,
            "carb_ratios": None,
            "insulin_sensitivity_factor": None,
            "correction_threshold": None,
            "exercise_correction_factor": None,
            "iob_calculation_method": None,
            "insulin_profile": None,
        }
        upsert_user_settings(user_sub, default_settings, is_admin_caller=_is_admin_user(user))
        settings = get_user_settings(user_sub)
    if _is_admin_user(user):
        settings["is_admin"] = True
    data_root = _user_data_dir(user_sub)
    garmin_session_status = _get_garmin_session_status(settings, data_root)
    settings["garmin_session_status"] = garmin_session_status
    settings["garmin_session_expired"] = garmin_session_status == "expired"
    return settings


@app.post('/api/user/settings')
@app.post('/api/settings')
def update_settings(settings: dict, user: dict = Depends(_require_user)):
    user_sub = user['sub']
    previous_settings = get_user_settings(user_sub) or {}
    try:
        upsert_user_settings(user_sub, settings, is_admin_caller=_is_admin_user(user))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    if previous_settings.get("garmin_email") and not settings.get("garmin_email"):
        _clear_garmin_tokenstore(_user_data_dir(user_sub), remove_dir=True)
        logger.info(f"Cleared Garmin Connect tokenstore on disconnect for user sub: {user_sub}", extra={"user_sub": user_sub})
    return {"status": "ok"}


@app.delete('/api/user/account')
def delete_account(user: dict = Depends(_require_user)):
    data_root = _user_data_dir(user['sub'])
    walk_ids = []
    if data_root.exists() and data_root.is_dir():
        walk_ids = [walk_dir.name for walk_dir in _iter_walk_dirs(data_root)]
    # Clear DB records
    delete_user_data(user['sub'], walk_ids)
    # Clear directory from disk
    if data_root.exists() and data_root.is_dir():
        shutil.rmtree(data_root, ignore_errors=True)
    return {"status": "ok"}


@app.post("/api/activities/{walk_id}/rename")
@app.post("/api/walks/{walk_id}/rename")
def rename_walk(
    walk_id: str,
    payload: dict,
    user: dict = Depends(_require_user),
):
    new_name = payload.get("name", "").strip()
    data_root = _user_data_dir(user['sub'])
    walk_dir = _find_walk_dir(walk_id, data_root)
    if walk_dir is None or not walk_dir.exists():
        raise HTTPException(status_code=404, detail="Walk not found")

    # 1. Update meta.json
    meta_file = walk_dir / "meta.json"
    meta = {}
    if meta_file.exists():
        try:
            meta = json.loads(meta_file.read_text(encoding="utf-8"))
        except Exception:
            pass
    meta["name"] = new_name
    meta_file.write_text(json.dumps(meta), encoding="utf-8")

    # 2. Update the walk_analytics table (if cached)
    from analytics.db import analytics_conn
    with analytics_conn() as conn:
        conn.execute(
            "UPDATE walk_analytics SET walk_name = ? WHERE walk_id = ?",
            (new_name, walk_id)
        )

    return {"status": "ok", "name": new_name}


@app.post("/api/activities/{walk_id}/rate")
@app.post("/api/walks/{walk_id}/rate")
def rate_walk(
    walk_id: str,
    payload: dict,
    user: dict = Depends(_require_user),
):
    rating = payload.get("rating")
    if rating is None or not isinstance(rating, int) or not (1 <= rating <= 5):
        raise HTTPException(status_code=400, detail="Rating must be an integer between 1 and 5")

    data_root = _user_data_dir(user['sub'])
    walk_dir = _find_walk_dir(walk_id, data_root)
    if walk_dir is None or not walk_dir.exists():
        raise HTTPException(status_code=404, detail="Walk not found")

    # 1. Update meta.json
    meta_file = walk_dir / "meta.json"
    meta = {}
    if meta_file.exists():
        try:
            meta = json.loads(meta_file.read_text(encoding="utf-8"))
        except Exception:
            pass
    meta["rating"] = rating
    meta_file.write_text(json.dumps(meta), encoding="utf-8")

    # 2. Update the walk_analytics table (if cached)
    from analytics.db import analytics_conn
    with analytics_conn() as conn:
        conn.execute(
            "UPDATE walk_analytics SET rating = ? WHERE walk_id = ?",
            (rating, walk_id)
        )

    return {"status": "ok", "rating": rating}


@app.post("/api/activities/{walk_id}/modality")
@app.post("/api/walks/{walk_id}/modality")
def update_activity_modality(
    walk_id: str,
    payload: dict,
    user: dict = Depends(_require_user),
):
    user_sub = user["sub"]
    raw_modality = payload.get("modality") if isinstance(payload, dict) else None
    if raw_modality is None or (isinstance(raw_modality, str) and raw_modality.strip().lower() in ("", "auto")):
        override_val = None
    elif isinstance(raw_modality, str) and raw_modality.strip().lower() in CANONICAL_MODALITIES:
        override_val = raw_modality.strip().lower()
    else:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid modality '{raw_modality}'. Expected one of {list(CANONICAL_MODALITIES)} or 'auto'.",
        )

    data_root = _user_data_dir(user_sub)
    walk_dir = _find_walk_dir(walk_id, data_root)
    if walk_dir is None or not walk_dir.exists():
        raise HTTPException(status_code=404, detail="Activity not found")

    meta_file = walk_dir / "meta.json"
    meta: dict = {}
    if meta_file.exists():
        try:
            meta = json.loads(meta_file.read_text(encoding="utf-8"))
        except Exception:
            meta = {}

    modality_auto = meta.get("modality_auto") or meta.get("modality") or "aerobic"
    if override_val is None:
        meta["modality_override"] = None
        meta["modality"] = modality_auto
        meta["modality_source"] = "auto"
    else:
        meta["modality_override"] = override_val
        meta["modality"] = override_val
        meta["modality_source"] = "override"
    meta["modality_auto"] = modality_auto
    meta_file.write_text(json.dumps(meta), encoding="utf-8")

    logger.info(
        f"Updated activity {walk_id} modality to '{meta['modality']}' (source={meta['modality_source']})",
        extra={"user_sub": user_sub},
    )

    _date, _name, recomputed_payload, _metrics = _get_walk_analysis_data(
        walk_id,
        persist_analytics=True,
        data_root=data_root,
    )
    return {
        "id": walk_id,
        "sport_type": recomputed_payload.get("sport_type") or meta.get("sport_type", "walking"),
        "modality": recomputed_payload.get("modality") or meta["modality"],
        "modality_auto": recomputed_payload.get("modality_auto") or modality_auto,
        "modality_override": recomputed_payload.get("modality_override"),
        "modality_source": recomputed_payload.get("modality_source") or meta["modality_source"],
        "analytics_recomputed": True,
    }


GARMIN_SESSION_EXPIRED_DETAIL = "Garmin Connect session expired. Please reconnect in Settings."


def _garmin_token_dir(data_root: Path) -> Path:
    return data_root / ".garminconnect"


def _garmin_expired_marker(data_root: Path) -> Path:
    return _garmin_token_dir(data_root) / ".session_expired"


def _clear_garmin_tokenstore(data_root: Path, remove_dir: bool = False) -> None:
    token_dir = _garmin_token_dir(data_root)
    if not token_dir.exists():
        return
    if remove_dir:
        shutil.rmtree(token_dir, ignore_errors=True)
        return
    for entry in token_dir.iterdir():
        try:
            if entry.is_dir():
                shutil.rmtree(entry, ignore_errors=True)
            else:
                entry.unlink()
        except OSError:
            pass


def _mark_garmin_session_expired(data_root: Path, reason: str = "") -> None:
    token_dir = _garmin_token_dir(data_root)
    token_dir.mkdir(parents=True, exist_ok=True)
    payload = {
        "expired_at": datetime.now(timezone.utc).isoformat(),
        "reason": str(reason or "Session expired")[:500],
    }
    try:
        _garmin_expired_marker(data_root).write_text(json.dumps(payload), encoding="utf-8")
    except OSError:
        pass


def _clear_garmin_session_expired(data_root: Path) -> None:
    marker = _garmin_expired_marker(data_root)
    if marker.exists():
        try:
            marker.unlink()
        except OSError:
            pass


def _clear_garmin_error_cooldowns(user_sub: str) -> None:
    try:
        from analytics.db import analytics_conn

        with analytics_conn() as conn:
            conn.execute(
                "DELETE FROM provider_sync_coverage WHERE user_sub = ? AND provider = 'garmin' AND status = 'error'",
                (user_sub,),
            )
    except Exception:
        pass


def _get_garmin_session_status(settings: dict | None, data_root: Path) -> str:
    if not settings or not settings.get("garmin_email"):
        return "disconnected"
    if _garmin_expired_marker(data_root).exists():
        return "expired"
    oauth2_file = _garmin_token_dir(data_root) / "oauth2_token.json"
    if oauth2_file.exists():
        try:
            token_data = json.loads(oauth2_file.read_text(encoding="utf-8"))
            refresh_exp = token_data.get("refresh_token_expires_at")
            if isinstance(refresh_exp, (int, float)) and refresh_exp > 0 and refresh_exp < time.time():
                return "expired"
            oauth1_file = _garmin_token_dir(data_root) / "oauth1_token.json"
            access_exp = token_data.get("expires_at")
            if not oauth1_file.exists() and isinstance(access_exp, (int, float)) and access_exp > 0 and access_exp < time.time():
                return "expired"
        except Exception:
            return "expired"
    return "connected"


@app.post("/api/garmin/login")
def garmin_login(
    payload: dict,
    user: dict = Depends(_require_user),
):
    email = payload.get("email", "").strip()
    password = payload.get("password", "")
    mfa_code = payload.get("mfa_code", "").strip()

    user_sub = user['sub']
    data_root = _user_data_dir(user_sub)
    token_store = str(_garmin_token_dir(data_root))
    os.makedirs(token_store, exist_ok=True)

    if mfa_code:
        logger.info(f"Received MFA code submission for user sub: {user_sub}", extra={"user_sub": user_sub})
        state = active_auth_attempts.get(user_sub)
        if not state:
            logger.warning(f"MFA submission failed: No active Garmin login session found for user sub: {user_sub}", extra={"user_sub": user_sub})
            raise HTTPException(status_code=400, detail="No active login session. Please restart connect.")
        try:
            state.mfa_code_queue.put(mfa_code, timeout=5)
            state.mfa_received.set()
        except queue.Full:
            logger.warning(f"MFA submission failed: queue full for user sub: {user_sub}", extra={"user_sub": user_sub})
            raise HTTPException(status_code=400, detail="MFA code already submitted or queue full.")

        completed = state.auth_completed.wait(timeout=15)
        if not completed:
            active_auth_attempts.pop(user_sub, None)
            logger.error(f"Garmin MFA login timed out completing MFA authentication for user sub: {user_sub}", extra={"user_sub": user_sub})
            raise HTTPException(status_code=504, detail="Garmin login timed out completing MFA authentication.")

        if state.error:
            err = state.error
            active_auth_attempts.pop(user_sub, None)
            logger.error(f"Garmin MFA login worker finished with error for user sub: {user_sub}. Error: {err}", extra={"user_sub": user_sub})
            raise HTTPException(status_code=400, detail=f"Login failed: {err}")

        # Update garmin_email and clear any expired session markers on success
        settings = get_user_settings(user_sub) or {}
        settings["garmin_email"] = email
        upsert_user_settings(user_sub, settings)
        _clear_garmin_session_expired(data_root)
        _clear_garmin_error_cooldowns(user_sub)

        active_auth_attempts.pop(user_sub, None)
        logger.info(f"Garmin MFA authentication succeeded for user sub: {user_sub}", extra={"user_sub": user_sub})
        return {"status": "success", "message": "Successfully authenticated with Garmin!", "garmin_session_status": "connected"}

    # Initial Auth Trigger — clear any stale/expired cached tokens so Garmin performs a fresh login
    logger.info(f"Initiating Garmin login connection trigger for user sub: {user_sub}, email: {email}", extra={"user_sub": user_sub})
    _clear_garmin_tokenstore(data_root, remove_dir=False)
    state = GarminAuthState()
    active_auth_attempts[user_sub] = state

    def garmin_login_worker():
        try:
            from garminconnect import Garmin

            def mfa_callback():
                state.mfa_requested.set()
                logger.info(f"Garmin login triggered MFA request for user sub: {user_sub}")
                try:
                    code = state.mfa_code_queue.get(timeout=120)  # Wait up to 2 mins
                    logger.info(f"MFA code received from queue for user sub: {user_sub}, completing login")
                    return code
                except queue.Empty:
                    logger.warning(f"Garmin MFA code input timed out for user sub: {user_sub}")
                    raise Exception("MFA validation timed out.")

            client = Garmin(
                email=email,
                password=password,
                prompt_mfa=mfa_callback,
            )
            client.login(tokenstore=token_store)
            state.auth_completed.set()
        except Exception as e:
            state.error = str(e)
            logger.error(f"Garmin login worker failed for user sub: {user_sub}. Error: {e}", exc_info=True)
            state.auth_completed.set()

    thread = threading.Thread(target=garmin_login_worker)
    thread.start()

    # Poll until either MFA is explicitly requested, auth completes, or timeout
    timeout_s = 20.0
    start_t = time.time()
    while time.time() - start_t < timeout_s:
        if state.mfa_requested.is_set():
            logger.info(f"Garmin login requires MFA challenge for user sub: {user_sub}")
            return {"status": "mfa_required"}
        if state.auth_completed.is_set():
            break
        time.sleep(0.1)

    if state.auth_completed.is_set():
        if state.error:
            err = state.error
            active_auth_attempts.pop(user_sub, None)
            logger.error(f"Garmin login failed on initial connection for user sub: {user_sub}. Error: {err}")
            clean_err = err
            if any(term in err.lower() for term in ["401", "authentication", "credentials", "invalid", "password", "login failed"]):
                clean_err = "Invalid Garmin email or password. Please verify your credentials and try again."
            raise HTTPException(status_code=400, detail=clean_err)

        # Immediate success (no MFA needed)
        settings = get_user_settings(user_sub) or {}
        settings["garmin_email"] = email
        upsert_user_settings(user_sub, settings)
        _clear_garmin_session_expired(data_root)
        _clear_garmin_error_cooldowns(user_sub)
        active_auth_attempts.pop(user_sub, None)
        logger.info(f"Garmin connection established successfully (no MFA required) for user sub: {user_sub}", extra={"user_sub": user_sub})
        return {"status": "success", "garmin_session_status": "connected"}

    if state.mfa_requested.is_set():
        logger.info(f"Garmin login requires MFA challenge for user sub: {user_sub}")
        return {"status": "mfa_required"}

    active_auth_attempts.pop(user_sub, None)
    logger.error(f"Garmin login timed out connecting for user sub: {user_sub}")
    raise HTTPException(status_code=504, detail="Garmin login timed out. Please check your connection and credentials and try again.")


def _import_single_garmin_activity(
    client,
    activity_id: str | int,
    act_data: dict | None,
    data_root: Path,
    user_sub: str,
    override_name: str | None = None,
    override_date: str | None = None,
    carelink_bytes: bytes | None = None,
    carelink_filename: str | None = None,
    gpx_bytes: bytes | None = None,
    gpx_filename: str | None = None,
) -> dict:
    return import_single_garmin_activity(
        client=client,
        activity_id=activity_id,
        act_data=act_data,
        data_root=data_root,
        user_sub=user_sub,
        find_reusable_carelink_fn=_find_reusable_carelink_csv,
        find_walk_dir_fn=lambda wid: _find_walk_dir(wid, data_root),
        get_walk_analysis_data_fn=lambda wid, persist_analytics=False: _get_walk_analysis_data(
            wid,
            persist_analytics=persist_analytics,
            data_root=data_root,
        ),
        fit_time_bounds_fn=_fit_time_bounds,
        fit_file_identity_fn=_fit_file_identity,
        refresh_walk_analytics_fn=refresh_walk_analytics_if_needed,
        get_glycemic_events_fn=get_glycemic_events_for_window,
        override_name=override_name,
        override_date=override_date,
        carelink_bytes=carelink_bytes,
        carelink_filename=carelink_filename,
        gpx_bytes=gpx_bytes,
        gpx_filename=gpx_filename,
    )


@app.get("/api/garmin/activities")
def get_garmin_activities(
    limit: int = 20,
    user: dict = Depends(_require_user),
):
    user_sub = user['sub']
    settings = get_user_settings(user_sub)
    if not settings or not settings.get("garmin_email"):
        raise HTTPException(status_code=400, detail="Garmin Connect not configured.")

    garmin_email = settings["garmin_email"]
    data_root = _user_data_dir(user_sub)
    client = _get_garmin_client(user_sub, data_root)

    try:
        activities = client.get_activities(0, min(max(1, limit), 50))
    except Exception as e:
        _raise_garmin_upstream_http_error(e, user_sub, data_root, default_status=502, default_prefix="Garmin API call failed")

    _clear_garmin_session_expired(data_root)

    imported_activity_ids = set()
    imported_start_times = set()
    for walk_dir in _iter_walk_dirs(data_root):
        meta = _load_walk_meta(walk_dir)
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


@app.post("/api/garmin/activities/import")
async def import_selected_garmin_activity(
    activity_id: str = Form(...),
    name: Optional[str] = Form(None),
    date: Optional[str] = Form(None),
    carelink_file: Optional[UploadFile] = File(None),
    gpx_file: Optional[UploadFile] = File(None),
    user: dict = Depends(_require_user),
):
    user_sub = user['sub']
    settings = get_user_settings(user_sub)
    if not settings or not settings.get("garmin_email"):
        raise HTTPException(status_code=400, detail="Garmin Connect not configured.")

    data_root = _user_data_dir(user_sub)
    client = _get_garmin_client(user_sub, data_root)

    carelink_bytes = None
    carelink_filename = None
    if carelink_file:
        carelink_bytes = await carelink_file.read()
        carelink_filename = carelink_file.filename

    gpx_bytes = None
    gpx_filename = None
    if gpx_file:
        gpx_bytes = await gpx_file.read()
        gpx_filename = gpx_file.filename

    try:
        imported_walk = _import_single_garmin_activity(
            client=client,
            activity_id=activity_id,
            act_data={"activityId": activity_id, "activityName": name or "Walk", "startTimeLocal": f"{date} 00:00:00" if date else None},
            data_root=data_root,
            user_sub=user_sub,
            override_name=name,
            override_date=date,
            carelink_bytes=carelink_bytes,
            carelink_filename=carelink_filename,
            gpx_bytes=gpx_bytes,
            gpx_filename=gpx_filename,
        )
    except Exception as e:
        _raise_garmin_upstream_http_error(e, user_sub, data_root, default_status=400, default_prefix="Failed to import Garmin activity")

    _clear_garmin_session_expired(data_root)
    return {"status": "ok", "walk": imported_walk}


def _get_garmin_client(user_sub: str, data_root: Path):
    settings = get_user_settings(user_sub)
    if not settings or not settings.get("garmin_email"):
        logger.warning(f"Garmin client init aborted: no Garmin email connected for user sub: {user_sub}", extra={"user_sub": user_sub})
        raise HTTPException(status_code=400, detail="Garmin Connect not configured.")
    garmin_email = settings["garmin_email"]
    token_store = str(_garmin_token_dir(data_root))
    from garminconnect import Garmin
    try:
        logger.info(f"Logging into Garmin using tokenstore at {token_store} for user sub: {user_sub}", extra={"user_sub": user_sub})
        client = Garmin(email=garmin_email, password="")
        client.login(tokenstore=token_store)
        return client
    except Exception as e:
        logger.error(f"Garmin session authentication failed for user sub: {user_sub}. Error: {e}", exc_info=True, extra={"user_sub": user_sub})
        _mark_garmin_session_expired(data_root, str(e))
        raise HTTPException(status_code=401, detail=GARMIN_SESSION_EXPIRED_DETAIL)


def _classify_garmin_upstream_error(exc: Exception) -> str:
    if (isinstance(exc, HTTPException) and exc.status_code == 401) or is_garmin_auth_error(exc):
        return "auth"
    if (isinstance(exc, HTTPException) and exc.status_code == 429) or _is_garmin_rate_limit_error(exc):
        return "rate_limit"
    return "other"


def _raise_garmin_upstream_http_error(
    exc: Exception,
    user_sub: str,
    data_root: Path,
    default_status: int = 502,
    default_prefix: str = "Garmin API call failed",
) -> None:
    if isinstance(exc, HTTPException):
        if exc.status_code == 401:
            _mark_garmin_session_expired(data_root, str(exc.detail))
        raise exc
    kind = _classify_garmin_upstream_error(exc)
    if kind == "auth":
        logger.error(
            f"Garmin Connect session expired during API call for user sub: {user_sub}. Error: {exc}",
            exc_info=True,
            extra={"user_sub": user_sub},
        )
        _mark_garmin_session_expired(data_root, str(exc))
        raise HTTPException(status_code=401, detail=GARMIN_SESSION_EXPIRED_DETAIL)
    if kind == "rate_limit":
        logger.warning(
            f"Garmin Connect rate-limited (429) for user sub: {user_sub}. Error: {exc}",
            extra={"user_sub": user_sub},
        )
        raise HTTPException(status_code=429, detail="Garmin Connect rate limit reached. Please retry later.")
    logger.error(f"{default_prefix} for user sub: {user_sub}. Error: {exc}", exc_info=True, extra={"user_sub": user_sub})
    raise HTTPException(status_code=default_status, detail=f"{default_prefix}: {exc}")


@app.get("/api/garmin/coverage")
def get_garmin_coverage_endpoint(
    start_date: str,
    end_date: str | None = None,
    user: dict = Depends(_require_user),
):
    user_sub = user["sub"]
    end_date_str = (end_date or start_date).strip()[:10]
    start_date_str = start_date.strip()[:10]
    try:
        dates = resolve_sync_date_range(start_date=start_date_str, end_date=end_date_str, default_days=1, max_days=90)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    settings = get_user_settings(user_sub) or {}
    max_lookback = int(settings.get("max_auto_fetch_days") or 30)
    cov_map = get_provider_coverage(user_sub, "garmin", dates)
    missing = get_missing_coverage_dates(user_sub, dates, provider="garmin", max_lookback_days=max_lookback)
    return {
        "provider": "garmin",
        "start_date": dates[0],
        "end_date": dates[-1],
        "coverage": list(cov_map.values()),
        "missing_dates": missing,
    }


@app.post("/api/garmin/auto-fetch")
def auto_fetch_garmin_endpoint(
    payload: dict | None = Body(default=None),
    user: dict = Depends(_require_user),
):
    user_sub = user["sub"]
    req = payload or {}
    req_dates = req.get("dates")
    start_date_req = req.get("start_date")
    end_date_req = req.get("end_date")
    include_walks = bool(req.get("include_walks", True))
    include_epochs = bool(req.get("include_epochs", True))
    force = bool(req.get("force", False))

    settings = get_user_settings(user_sub) or {}
    if not settings.get("garmin_email"):
        raise HTTPException(status_code=400, detail="Garmin Connect not configured for user. Please connect account in settings.")

    max_lookback = int(settings.get("max_auto_fetch_days") or 30)

    if not settings.get("auto_fetch_garmin", True) and not force:
        logger.info(
            f"Auto-fetch Garmin skipped for user sub: {user_sub}: auto_fetch_garmin is disabled in user settings.",
            extra={"user_sub": user_sub},
        )
        return {
            "status": "disabled",
            "requested_dates": req_dates or ([start_date_req] if start_date_req else []),
            "fetched_dates": [],
            "skipped_dates": [{"date": d, "reason": "auto_fetch_disabled"} for d in (req_dates or [])],
            "epochs_upserted": 0,
            "walks_imported": [],
        }

    if req_dates is not None and isinstance(req_dates, list):
        target_dates = sorted({str(d).strip()[:10] for d in req_dates if str(d).strip()[:10]})
    else:
        try:
            target_dates = resolve_sync_date_range(
                start_date=start_date_req,
                end_date=end_date_req,
                default_days=1,
                max_days=max_lookback,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc))

    if not target_dates:
        return {
            "status": "ok",
            "requested_dates": [],
            "fetched_dates": [],
            "skipped_dates": [],
            "epochs_upserted": 0,
            "walks_imported": [],
        }

    logger.info(
        f"Auto-fetch Garmin triggered for user sub: {user_sub}: {len(target_dates)} dates ({target_dates[0]} to {target_dates[-1]}), force={force}",
        extra={"user_sub": user_sub},
    )

    cov_map = get_provider_coverage(user_sub, "garmin", target_dates)
    now_dt = datetime.now(timezone.utc)
    min_allowed_date_str = (now_dt.date() - timedelta(days=max(1, max_lookback))).isoformat()

    if not force:
        missing_dates = get_missing_coverage_dates(user_sub, target_dates, provider="garmin", max_lookback_days=max_lookback)
    else:
        missing_dates = target_dates

    skipped_dates: list[dict] = []
    for d in target_dates:
        if d in missing_dates:
            continue
        if d < min_allowed_date_str:
            reason = "beyond_lookback_window"
        else:
            rec = cov_map.get(d)
            if not rec:
                reason = "already_cached_or_empty"
            elif rec.get("status") == "empty":
                reason = "known_empty_permanent"
            elif rec.get("status") == "synced":
                reason = "already_synced"
            elif rec.get("status") == "unavailable":
                reason = "unavailable"
            elif rec.get("cooldown_until_utc"):
                reason = "cooldown_active"
            else:
                reason = "already_cached_or_empty"
        skipped_dates.append({"date": d, "reason": reason})

    # Acquire per-date in-flight deduplication locks (FR-008)
    acquired_guards: list[tuple[str, InFlightFetchGuard]] = []
    dates_to_fetch: list[str] = []
    for d in missing_dates:
        guard = acquire_garmin_fetch_lock(user_sub, d, provider="garmin")
        if guard.__enter__():
            acquired_guards.append((d, guard))
            dates_to_fetch.append(d)
        else:
            skipped_dates.append({"date": d, "reason": "in_progress"})

    logger.info(
        f"Auto-fetch coverage evaluation for user sub: {user_sub}: {len(skipped_dates)} date(s) skipped (cached/cooldown/in_progress), {len(dates_to_fetch)} date(s) to fetch",
        extra={"user_sub": user_sub},
    )

    if not dates_to_fetch:
        return {
            "status": "ok",
            "requested_dates": target_dates,
            "fetched_dates": [],
            "skipped_dates": skipped_dates,
            "epochs_upserted": 0,
            "walks_imported": [],
        }

    def _record_upstream_error_and_raise(exc: Exception, affected_dates: list[str]) -> None:
        kind = _classify_garmin_upstream_error(exc)
        err_now = datetime.now(timezone.utc)
        err_now_iso = err_now.isoformat()
        cooldown_iso = (err_now + timedelta(minutes=5)).isoformat()
        if kind == "auth":
            msg = GARMIN_SESSION_EXPIRED_DETAIL
            _mark_garmin_session_expired(data_root, str(exc))
            for d in affected_dates:
                upsert_provider_coverage(
                    user_sub=user_sub,
                    local_date=d,
                    status="error",
                    provider="garmin",
                    last_attempt_utc=err_now_iso,
                    cooldown_until_utc=cooldown_iso,
                    error_message=msg,
                )
            raise HTTPException(status_code=401, detail=msg)
        if kind == "rate_limit":
            msg = "Upstream rate limit cooldown active for requested dates. Please retry later."
            for d in affected_dates:
                upsert_provider_coverage(
                    user_sub=user_sub,
                    local_date=d,
                    status="error",
                    provider="garmin",
                    last_attempt_utc=err_now_iso,
                    cooldown_until_utc=cooldown_iso,
                    error_message=msg,
                )
            logger.warning(
                f"Garmin auto-fetch rate-limited (429) for user sub: {user_sub}; 5-minute cooldown applied.",
                extra={"user_sub": user_sub},
            )
            raise HTTPException(status_code=429, detail=msg)
        for d in affected_dates:
            upsert_provider_coverage(
                user_sub=user_sub,
                local_date=d,
                status="error",
                provider="garmin",
                last_attempt_utc=err_now_iso,
                cooldown_until_utc=cooldown_iso,
                error_message=str(getattr(exc, "detail", exc)),
            )
        raise exc

    try:
        data_root = _user_data_dir(user_sub)
        try:
            client = _get_garmin_client(user_sub, data_root)
        except Exception as exc:
            _record_upstream_error_and_raise(exc, dates_to_fetch)

        try:
            walks_imported = []
            if include_walks:
                walks_imported = auto_import_garmin_workouts_for_dates(
                    client=client,
                    user_sub=user_sub,
                    dates=dates_to_fetch,
                    data_root=data_root,
                    import_single_activity_fn=_import_single_garmin_activity,
                    iter_walk_dirs_fn=_iter_walk_dirs,
                    load_walk_meta_fn=_load_walk_meta,
                    refresh_walk_analytics_fn=refresh_walk_analytics_if_needed,
                    find_walk_dir_fn=lambda wid: _find_walk_dir(wid, data_root),
                    get_walk_analysis_data_fn=lambda wid, persist_analytics=False: _get_walk_analysis_data(
                        wid,
                        persist_analytics=persist_analytics,
                        data_root=data_root,
                    ),
                    fit_time_bounds_fn=_fit_time_bounds,
                    get_glycemic_events_fn=get_glycemic_events_for_window,
                )

            walk_windows, linked_by_date = _get_user_walk_windows_and_summaries(user_sub, data_root)
            walks_count_by_date = {d: len(linked_by_date.get(d, [])) for d in dates_to_fetch}

            all_epochs = []
            all_summaries = []
            cov_records: dict[str, dict] = {}
            if include_epochs:
                all_epochs, all_summaries, cov_records = fetch_garmin_epochs_with_coverage(
                    client=client,
                    user_sub=user_sub,
                    dates=dates_to_fetch,
                    walk_windows=walk_windows,
                    walks_count_by_date=walks_count_by_date,
                    upsert_epochs_fn=upsert_activity_epochs,
                    upsert_summary_fn=upsert_daily_wellness_summary,
                    upsert_coverage_fn=upsert_provider_coverage,
                )
            else:
                now_iso = datetime.now(timezone.utc).isoformat()
                for d_str in dates_to_fetch:
                    w_cnt = walks_count_by_date.get(d_str, 0)
                    upsert_provider_coverage(
                        user_sub=user_sub,
                        local_date=d_str,
                        status="synced" if w_cnt > 0 else "empty",
                        provider="garmin",
                        epoch_count=0,
                        has_walks=1 if w_cnt > 0 else 0,
                        walks_count=w_cnt,
                        last_attempt_utc=now_iso,
                    )
                    cov_records[d_str] = {"local_date": d_str, "status": "synced" if w_cnt > 0 else "empty"}
        except Exception as exc:
            _record_upstream_error_and_raise(exc, dates_to_fetch)

        epochs_count = len(all_epochs)
        fetched_ok_dates = [d for d in dates_to_fetch if cov_records.get(d, {}).get("status") != "error"]

        # Recompute daily analytics for touched dates
        touched_dates = sorted(set(fetched_ok_dates))
        for d_str in touched_dates:
            try:
                get_or_compute_daily_analytics(
                    user_sub=user_sub,
                    local_date=d_str,
                    force=True,
                    linked_walks=linked_by_date.get(d_str, []),
                )
            except Exception as exc:
                logger.warning(
                    f"Failed to recompute daily analytics for {d_str}: {exc}",
                    extra={"user_sub": user_sub},
                )

        _clear_garmin_session_expired(data_root)
        logger.info(
            f"Auto-fetch Garmin completed for user sub: {user_sub}: {epochs_count} epochs upserted, {len(walks_imported)} walk(s) imported across {len(touched_dates)} day(s)",
            extra={"user_sub": user_sub},
        )

        return {
            "status": "ok",
            "requested_dates": target_dates,
            "fetched_dates": fetched_ok_dates,
            "skipped_dates": skipped_dates,
            "epochs_upserted": epochs_count,
            "walks_imported": walks_imported,
        }
    finally:
        for _, guard in acquired_guards:
            guard.__exit__(None, None, None)


@app.post("/api/garmin/sync")
def sync_garmin_walks(
    payload: dict | None = Body(default=None),
    user: dict = Depends(_require_user),
):
    user_sub = user['sub']
    req = payload or {}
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
        raise HTTPException(status_code=400, detail=str(exc))

    logger.info(
        f"Starting Garmin sync for user sub: {user_sub} "
        f"({sync_dates[0]} to {sync_dates[-1]}, walks={include_walks}, epochs={include_epochs})"
    )
    settings = get_user_settings(user_sub)
    if not settings or not settings.get("garmin_email"):
        logger.warning(f"Garmin sync aborted: no Garmin email connected for user sub: {user_sub}")
        raise HTTPException(status_code=400, detail="Garmin Connect not configured.")

    data_root = _user_data_dir(user_sub)
    client = _get_garmin_client(user_sub, data_root)

    imported_walks = []
    if include_walks and hasattr(client, "get_activities"):
        try:
            logger.info(f"Fetching recent Garmin activities list for user sub: {user_sub}", extra={"user_sub": user_sub})
            activities = client.get_activities(0, 10)
            logger.info(f"Successfully fetched {len(activities)} activities from Garmin API", extra={"user_sub": user_sub})
        except Exception as e:
            _raise_garmin_upstream_http_error(e, user_sub, data_root, default_status=502, default_prefix="Garmin API call failed")

        for act in activities:
            if not is_supported_garmin_activity(act):
                continue
            act_type = act.get("activityType", {}).get("typeKey") if isinstance(act.get("activityType"), dict) else act.get("activityType")
            activity_id = act["activityId"]
            start_time_str = act.get("startTimeLocal")

            logger.debug(f"Evaluating Garmin activity {activity_id} ({act_type}) start time: {start_time_str}")

            if not start_time_str:
                continue
            act_date = start_time_str.split(" ")[0]
            if (start_date_req or end_date_req) and act_date not in sync_dates:
                continue

            # Duplicate checking
            matching_walk_dir = None
            for walk_dir in _iter_walk_dirs(data_root):
                meta = _load_walk_meta(walk_dir)
                if meta.get("garmin_activity_id") == str(activity_id) or meta.get("start_time") == act.get("startTimeGMT"):
                    matching_walk_dir = walk_dir
                    break

            if matching_walk_dir is not None:
                # If already imported but lacks any CGM/CareLink CSV, check if aligning CGM data is now available in DB
                if not list(matching_walk_dir.glob("*.csv")):
                    attached = attach_aligning_cgm_to_walk(
                        walk_dir=matching_walk_dir,
                        user_sub=user_sub,
                        get_glycemic_events_fn=get_glycemic_events_for_window,
                        fit_time_bounds_fn=_fit_time_bounds,
                    )
                    if attached:
                        meta = _load_walk_meta(matching_walk_dir)
                        refresh_walk_analytics_if_needed(
                            meta["id"],
                            force=True,
                            find_walk_dir=lambda wid: _find_walk_dir(wid, data_root),
                            get_walk_analysis_data=lambda wid, persist_analytics=False: _get_walk_analysis_data(
                                wid,
                                persist_analytics=persist_analytics,
                                data_root=data_root,
                            ),
                        )
                        logger.info(f"Attached aligning CGM data to existing walk {meta['id']}")
                        imported_walks.append({"id": meta["id"], "name": meta.get("name"), "date": meta.get("date"), "cgm_updated": True})
                logger.debug(f"Garmin activity {activity_id} already imported. Skipping.")
                continue

            try:
                walk_info = _import_single_garmin_activity(
                    client=client,
                    activity_id=activity_id,
                    act_data=act,
                    data_root=data_root,
                    user_sub=user_sub,
                )
                imported_walks.append(walk_info)
            except Exception as e:
                if _classify_garmin_upstream_error(e) in ("auth", "rate_limit"):
                    _raise_garmin_upstream_http_error(e, user_sub, data_root, default_status=502, default_prefix="Garmin activity download failed")
                logger.error(f"Failed to import activity {activity_id}: {e}", exc_info=True, extra={"user_sub": user_sub})
                continue

    epochs_upserted = 0
    if include_epochs:
        walk_windows, linked_by_date = _get_user_walk_windows_and_summaries(user_sub, data_root)
        try:
            epochs_rows, summary_rows = fetch_garmin_epochs_for_dates(
                client=client,
                dates=sync_dates,
                walk_windows=walk_windows,
            )
        except Exception as e:
            _raise_garmin_upstream_http_error(e, user_sub, data_root, default_status=502, default_prefix="Garmin epoch fetch failed")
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

    _clear_garmin_session_expired(data_root)
    settings["last_garmin_sync_at"] = datetime.now(timezone.utc).isoformat()
    upsert_user_settings(user_sub, settings)

    return {
        "status": "ok",
        "start_date": sync_dates[0],
        "end_date": sync_dates[-1],
        "days_synced": len(sync_dates),
        "epochs_upserted": epochs_upserted,
        "imported": imported_walks,
        "imported_activities": imported_walks,
        "walks_imported": imported_walks,
    }



@app.post("/api/carelink/upload-token")
async def carelink_upload_token(
    file: UploadFile = File(...),
    user: dict = Depends(_require_user),
):
    user_sub = user['sub']
    logger.info(f"Received CareLink login tokens upload request for user sub: {user_sub}")
    data_root = _user_data_dir(user_sub)
    carelink_dir = data_root / ".carelink"
    carelink_dir.mkdir(exist_ok=True)

    try:
        content = await file.read()
        token_data = json.loads(content.decode("utf-8"))
    except Exception as e:
        logger.error(f"CareLink token upload failed: Invalid JSON format for user sub: {user_sub}. Error: {e}", exc_info=True)
        raise HTTPException(status_code=400, detail=f"Invalid JSON file: {e}")

    required_fields = ["access_token", "refresh_token", "scope", "client_id"]
    for f in required_fields:
        if f not in token_data:
            logger.warning(f"CareLink token upload failed: Missing required field '{f}' for user sub: {user_sub}")
            raise HTTPException(status_code=400, detail=f"Missing required field in token file: {f}")

    token_path = carelink_dir / "logindata.json"
    token_path.write_bytes(content)
    logger.info(f"Wrote CareLink tokens to {token_path}. Running connection test...")

    from carelink_client2 import CareLinkClient
    try:
        client = CareLinkClient(tokenFile=str(token_path))
        success = client.init()
        if not success:
            raise Exception("CareLinkClient initialization failed.")
        logger.info(f"CareLink connection test completed successfully for user sub: {user_sub}")
    except Exception as e:
        logger.error(f"CareLink connection test failed for user sub: {user_sub}. Error: {e}", exc_info=True)
        if token_path.exists():
            token_path.unlink()
        raise HTTPException(status_code=400, detail=f"CareLink connection test failed: {e}")

    payload = client._get_access_token_payload(token_data)
    username = None
    if payload and "token_details" in payload:
        username = payload["token_details"].get("preferred_username")
    if not username:
        username = "Connected CareLink Account"

    settings = get_user_settings(user_sub) or {}
    settings["carelink_email"] = username
    upsert_user_settings(user_sub, settings)

    logger.info(f"Successfully configured CareLink integration for username: {username}, user sub: {user_sub}")
    return {"status": "success", "username": username}


def _sync_glycemic_events_to_overlapping_walks(
    user_sub: str,
    data_root: Path,
    events: list[dict],
    csv_filename: str = "carelink_sync.csv",
) -> list[dict]:
    _ = user_sub
    if not events or not data_root.exists():
        return []
    return sync_glycemic_events_to_overlapping_walks(
        walk_dirs=_iter_walk_dirs(data_root),
        load_walk_meta_fn=_load_walk_meta,
        find_walk_dir_fn=lambda wid: _find_walk_dir(wid, data_root),
        get_walk_analysis_data_fn=lambda wid, persist_analytics=False: _get_walk_analysis_data(
            wid,
            persist_analytics=persist_analytics,
            data_root=data_root,
        ),
        events=events,
        csv_filename=csv_filename,
        fit_time_bounds_fn=_fit_time_bounds,
        refresh_walk_analytics_fn=refresh_walk_analytics_if_needed,
    )


@app.post("/api/carelink/sync")
def sync_carelink_data(
    payload: dict | None = Body(default=None),
    user: dict = Depends(_require_user),
):
    user_sub = user['sub']
    req = payload or {}
    allowed_dates: set[str] | None = None
    if req.get("start_date") or req.get("end_date"):
        try:
            date_list = resolve_sync_date_range(
                start_date=req.get("start_date"),
                end_date=req.get("end_date"),
                default_days=7,
                max_days=30,
            )
            allowed_dates = set(date_list)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc))

    logger.info(f"Starting CareLink automated sync for user sub: {user_sub}")
    settings = get_user_settings(user_sub)
    if not settings or not settings.get("carelink_email"):
        logger.warning(f"CareLink sync aborted: CareLink not connected for user sub: {user_sub}")
        raise HTTPException(status_code=400, detail="CareLink not configured.")

    data_root = _user_data_dir(user_sub)
    token_path = data_root / ".carelink" / "logindata.json"
    if not token_path.exists():
        logger.error(f"CareLink sync failed: token file not found at {token_path} for user sub: {user_sub}")
        raise HTTPException(status_code=400, detail="CareLink token file not found. Please reconnect.")

    from carelink_client2 import CareLinkClient
    try:
        logger.info(f"Connecting to CareLink using tokens file for user sub: {user_sub}")
        client = CareLinkClient(tokenFile=str(token_path))
        if not client.init():
            raise Exception("Failed to initialize CareLink client.")
        logger.info(f"Fetching recent data from CareLink API for user sub: {user_sub}")
        recent_data = client.getRecentData()
        if not recent_data:
            raise Exception("No data returned from CareLink.")
    except Exception as e:
        logger.error(f"CareLink connection or data fetch failed for user sub: {user_sub}. Error: {e}", exc_info=True)
        raise HTTPException(status_code=401, detail=f"CareLink sync failed: {e}. Please re-authenticate.")

    if "patientData" in recent_data:
        recent_data = recent_data["patientData"]

    sgs = recent_data.get("sgs", [])
    markers = recent_data.get("markers", [])
    logger.info(f"Retrieved {len(sgs)} glucose readings and {len(markers)} markers from CareLink API")

    # Persist 24-hour glycemic_events for daily & range correlation views
    normalized_events = normalize_carelink_api_payload(
        recent_data,
        allowed_dates=allowed_dates,
    )
    events_upserted = 0
    if normalized_events:
        events_upserted = upsert_glycemic_events(user_sub, normalized_events)
        _, linked_by_date = _get_user_walk_windows_and_summaries(user_sub, data_root)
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

    walks_updated = sync_carelink_raw_to_overlapping_walks(
        walk_dirs=_iter_walk_dirs(data_root),
        load_walk_meta_fn=_load_walk_meta,
        find_walk_dir_fn=lambda wid: _find_walk_dir(wid, data_root),
        get_walk_analysis_data_fn=lambda wid, persist_analytics=False: _get_walk_analysis_data(
            wid,
            persist_analytics=persist_analytics,
            data_root=data_root,
        ),
        sgs=sgs,
        markers=markers,
        fit_time_bounds_fn=_fit_time_bounds,
        refresh_walk_analytics_fn=refresh_walk_analytics_if_needed,
    )

    settings["last_cgm_sync_at"] = datetime.now(timezone.utc).isoformat()
    settings["cgm_provider"] = "carelink"
    upsert_user_settings(user_sub, settings)

    logger.info(f"CareLink automated sync completed successfully. Synced {len(walks_updated)} walk(s) and {events_upserted} event(s).")
    return {
        "status": "ok",
        "events_upserted": events_upserted,
        "synced_walks": walks_updated,
    }


@app.post("/api/dexcom/login")
def dexcom_login_endpoint(
    payload: dict = Body(...),
    user: dict = Depends(_require_user),
):
    user_sub = user['sub']
    username = (payload.get("username") or "").strip()
    password = payload.get("password") or ""
    region = (payload.get("region") or "ous").strip().lower()
    if region not in ("us", "ous"):
        raise HTTPException(status_code=400, detail="region must be 'us' or 'ous'")
    if not username or not password:
        raise HTTPException(status_code=400, detail="Dexcom username and password are required.")

    data_root = _user_data_dir(user_sub)
    token_path = data_root / ".dexcom" / "session.json"

    try:
        client = DexcomShareClient(
            username=username,
            password=password,
            region=region,
            token_path=token_path,
        )
        session_id = client.authenticate()
    except Exception as exc:
        logger.error(f"Dexcom login failed for user {user_sub}: {exc}", exc_info=True)
        raise HTTPException(status_code=400, detail=f"Dexcom authentication failed: {exc}")

    settings = get_user_settings(user_sub) or {}
    settings["dexcom_username"] = username
    settings["dexcom_region"] = region
    settings["cgm_provider"] = "dexcom"
    upsert_user_settings(user_sub, settings)

    return {
        "status": "success",
        "username": username,
        "region": region,
        "session_id": session_id,
    }


@app.post("/api/dexcom/sync")
def dexcom_sync_endpoint(
    payload: dict | None = Body(default=None),
    user: dict = Depends(_require_user),
):
    user_sub = user['sub']
    req = payload or {}
    try:
        sync_dates = resolve_sync_date_range(
            start_date=req.get("start_date"),
            end_date=req.get("end_date"),
            default_days=7,
            max_days=30,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    settings = get_user_settings(user_sub) or {}
    username = settings.get("dexcom_username")
    region = settings.get("dexcom_region") or "ous"
    if not username:
        raise HTTPException(status_code=400, detail="Dexcom Share not configured. Please connect in Settings.")

    data_root = _user_data_dir(user_sub)
    token_path = data_root / ".dexcom" / "session.json"
    if not token_path.exists():
        raise HTTPException(status_code=400, detail="Dexcom session file not found. Please reconnect.")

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
        logger.error(f"Dexcom sync failed for user {user_sub}: {exc}", exc_info=True)
        raise HTTPException(status_code=401, detail=f"Dexcom sync failed: {exc}")

    events_upserted = upsert_glycemic_events(user_sub, events) if events else 0
    walks_updated = _sync_glycemic_events_to_overlapping_walks(
        user_sub,
        data_root,
        events,
        csv_filename="dexcom_sync.csv",
    )

    _, linked_by_date = _get_user_walk_windows_and_summaries(user_sub, data_root)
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

    settings["last_cgm_sync_at"] = datetime.now(timezone.utc).isoformat()
    upsert_user_settings(user_sub, settings)

    return {
        "status": "ok",
        "start_date": sync_dates[0],
        "end_date": sync_dates[-1],
        "events_upserted": events_upserted,
        "days_updated": len(touched_dates),
        "synced_walks": walks_updated,
    }


@app.post("/api/telemetry/import")
async def import_telemetry_csv_endpoint(
    file: UploadFile = File(...),
    provider: str = Form("auto"),
    tz_offset_mins: int = Form(0),
    user: dict = Depends(_require_user),
):
    user_sub = user['sub']
    raw_bytes = await file.read()
    try:
        csv_text = raw_bytes.decode("utf-8-sig")
    except UnicodeDecodeError:
        csv_text = raw_bytes.decode("latin-1", errors="replace")

    try:
        detected_provider, source_unit, events = detect_and_parse_telemetry_csv(
            csv_text=csv_text,
            provider=provider,
            tz_offset_mins=tz_offset_mins,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    if not events:
        raise HTTPException(
            status_code=400,
            detail="No valid glucose, insulin, or carbohydrate records found in the uploaded CSV file.",
        )

    events_ingested = upsert_glycemic_events(user_sub, events)
    data_root = _user_data_dir(user_sub)
    walks_updated = _sync_glycemic_events_to_overlapping_walks(
        user_sub,
        data_root,
        events,
        csv_filename=f"{detected_provider}_import.csv",
    )

    _, linked_by_date = _get_user_walk_windows_and_summaries(user_sub, data_root)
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

    settings = get_user_settings(user_sub) or {}
    settings["last_cgm_sync_at"] = datetime.now(timezone.utc).isoformat()
    if not settings.get("cgm_provider") or settings.get("cgm_provider") == "none":
        settings["cgm_provider"] = detected_provider
    upsert_user_settings(user_sub, settings)

    return {
        "status": "ok",
        "detected_provider": detected_provider,
        "source_unit": source_unit,
        "events_ingested": events_ingested,
        "date_range": {
            "start_date": touched_dates[0] if touched_dates else None,
            "end_date": touched_dates[-1] if touched_dates else None,
        },
        "days_updated": len(touched_dates),
        "walks_updated": len(walks_updated),
    }


@app.get("/api/system/logs")
def get_system_logs(
    category: str | None = None,
    auth_only: bool = False,
    exclude_connection: bool = False,
    is_connection: bool | None = None,
    level: str | None = None,
    service: str | None = None,
    search: str | None = None,
    target_user_sub: str | None = None,
    limit: int = 100,
    offset: int = 0,
    user: dict = Depends(_require_user),
):
    user_sub = user['sub']
    is_admin = _is_admin_user(user)
    effective_target = target_user_sub if is_admin else None

    logs, total = query_system_logs(
        category=category,
        auth_only=auth_only,
        exclude_connection=exclude_connection,
        is_connection=is_connection,
        level=level,
        service=service,
        search=search,
        user_sub=user_sub,
        target_user_sub=effective_target,
        is_admin=is_admin,
        limit=min(max(1, limit), 500),
        offset=max(0, offset),
    )
    summary = get_logs_summary(
        user_sub=user_sub,
        target_user_sub=effective_target,
        is_admin=is_admin,
    )
    if is_admin and effective_target and effective_target != user_sub:
        log_system_event(
            level="INFO",
            category="system",
            service="admin",
            message=f"Admin {user_sub} queried diagnostic logs for target={effective_target} ({total} matching)",
            user_sub=user_sub,
            details={
                "admin_sub": user_sub,
                "target_user_sub": effective_target,
                "total": total,
            },
        )
    return {
        "logs": logs,
        "total": total,
        "summary": summary,
        "is_admin": is_admin,
    }


@app.get("/api/system/logs/summary")
def get_system_logs_summary(
    target_user_sub: str | None = None,
    user: dict = Depends(_require_user),
):
    user_sub = user['sub']
    is_admin = _is_admin_user(user)
    effective_target = target_user_sub if is_admin else None
    return get_logs_summary(
        user_sub=user_sub,
        target_user_sub=effective_target,
        is_admin=is_admin,
    )


@app.post("/api/system/logs/clear")
def clear_system_logs_endpoint(
    payload: dict = Body(default={}),
    user: dict = Depends(_require_user),
):
    user_sub = user['sub']
    is_admin = _is_admin_user(user)
    before_ts = payload.get("before_timestamp")

    if is_admin:
        all_users = bool(payload.get("all_users", False))
        target_user = payload.get("target_user_sub")
        cleared = clear_system_logs(
            user_sub=user_sub,
            before_timestamp=before_ts,
            all_users=all_users,
            target_user_sub=target_user,
            is_admin=True,
        )
        log_system_event(
            level="INFO",
            category="system",
            service="admin",
            message=f"Admin {user_sub} cleared {cleared} system logs (all_users={all_users}, target={target_user})",
            user_sub=user_sub,
            details={"admin_sub": user_sub, "cleared_count": cleared, "all_users": all_users, "target_user_sub": target_user},
        )
    else:
        cleared = clear_system_logs(
            user_sub=user_sub,
            before_timestamp=before_ts,
            all_users=False,
            target_user_sub=None,
            is_admin=False,
        )
    return {"status": "ok", "cleared_count": cleared}


@app.post("/api/system/logs/test")
def emit_test_system_log(
    payload: dict = Body(...),
    user: dict = Depends(_require_user),
):
    user_sub = user['sub']
    log_id = log_system_event(
        level=payload.get("level", "INFO"),
        message=payload.get("message", "Test system log event"),
        category=payload.get("category"),
        service=payload.get("service", "test"),
        details=payload.get("details"),
        user_sub=user_sub,
        is_auth_issue=payload.get("is_auth_issue"),
        is_connection_issue=payload.get("is_connection_issue"),
    )
    return {"status": "ok", "log_id": log_id}





