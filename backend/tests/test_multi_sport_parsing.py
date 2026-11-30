"""Tests for multi-sport binary FIT parsing, Garmin multi-sport sync, and legacy walk compatibility."""

from __future__ import annotations

import json
import os
import struct
import sys
import types
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

TEST_DB_FILE = Path(__file__).resolve().parent / "test_analytics_multisport.sqlite3"
os.environ["ANALYTICS_DB_URL"] = f"sqlite:///{TEST_DB_FILE.as_posix()}"
os.environ["WALKIES_DEV_BYPASS_AUTH"] = "1"

from fastapi.testclient import TestClient
import main
from main import app, _require_user, _user_data_dir
from analytics.db import init_analytics_db, upsert_user_settings
from telemetry.walk_parsers import FIT_EPOCH, _fit_activity_metadata, _parse_fit_records
from telemetry.activity_types import normalize_fit_sport, normalize_garmin_type_key


def _build_synthetic_fit(
    *,
    sport_id: int | None = 1,
    sub_sport_id: int | None = 2,
    use_sport_msg_fallback: bool = False,
    records: list[dict] | None = None,
    laps: list[dict] | None = None,
    use_compressed_timestamps: bool = False,
    serial_number: int = 123456,
    time_created_offset: int = 0,
) -> bytes:
    """Construct a valid minimal little-endian FIT binary file with file_id, session/sport, lap, and record messages."""
    body = bytearray()

    base_dt = datetime(2026, 9, 10, 8, 0, 0, tzinfo=timezone.utc)
    base_ts = int((base_dt - FIT_EPOCH).total_seconds()) + time_created_offset

    # Local 0: file_id (global 0): type(0,1), manufacturer(1,2), product(2,2), serial(3,4), time_created(4,4)
    body.extend(struct.pack("<BBBH B", 0x40, 0, 0, 0, 5))
    body.extend(struct.pack("<BBB BBB BBB BBB BBB", 0, 1, 0, 1, 2, 132, 2, 2, 132, 3, 4, 140, 4, 4, 134))
    body.extend(struct.pack("<B BHHII", 0x00, 4, 1, 100, serial_number, base_ts))

    # Local 1: session (global 18) or sport (global 12)
    if use_sport_msg_fallback and sport_id is not None:
        body.extend(struct.pack("<BBBHB", 0x41, 0, 0, 12, 2))
        body.extend(struct.pack("<BBB BBB", 0, 1, 0, 1, 1, 0))
        body.extend(struct.pack("<BBB", 0x01, sport_id, sub_sport_id if sub_sport_id is not None else 0xFF))
    elif sport_id is not None:
        # session (18): sport(5,1), sub_sport(6,1), total_elapsed(7,4), total_dist(9,4), total_cal(11,2), avg_power(20,2), max_power(21,2)
        body.extend(struct.pack("<BBBHB", 0x41, 0, 0, 18, 7))
        body.extend(struct.pack(
            "<BBB BBB BBB BBB BBB BBB BBB",
            5, 1, 0,
            6, 1, 0,
            7, 4, 134,
            9, 4, 134,
            11, 2, 132,
            20, 2, 132,
            21, 2, 132,
        ))
        body.extend(struct.pack(
            "<BBBIIHHH",
            0x01,
            sport_id,
            sub_sport_id if sub_sport_id is not None else 0xFF,
            1800 * 1000,
            5000 * 100 if sport_id in (1, 2, 11) else 0,
            420,
            215 if sport_id == 2 else 0xFFFF,
            390 if sport_id == 2 else 0xFFFF,
        ))

    # Local 2: lap (global 19): start_time(2,4), elapsed(7,4), dist(9,4), avg_hr(15,1), max_hr(16,1), avg_power(19,2), intensity(23,1)
    if laps:
        body.extend(struct.pack("<BBBHB", 0x42, 0, 0, 19, 7))
        body.extend(struct.pack(
            "<BBB BBB BBB BBB BBB BBB BBB",
            2, 4, 134,
            7, 4, 134,
            9, 4, 134,
            15, 1, 2,
            16, 1, 2,
            19, 2, 132,
            23, 1, 0,
        ))
        for lap in laps:
            body.extend(struct.pack(
                "<BIIIBBHB",
                0x02,
                base_ts + int(lap.get("offset_s", 0)),
                int(lap.get("elapsed_s", 300) * 1000),
                int(lap.get("dist_m", 0) * 100),
                int(lap.get("avg_hr", 0xFF)),
                int(lap.get("max_hr", 0xFF)),
                int(lap.get("avg_power_w", 0xFFFF)),
                int(lap.get("intensity", 0xFF)),
            ))

    # Local 3: record (global 20)
    recs = records or []
    if recs:
        if use_compressed_timestamps:
            # First record with normal header + timestamp(253) on local 4, subsequent via compressed local 3 (no 253)
            body.extend(struct.pack("<BBBHB", 0x44, 0, 0, 20, 4))
            body.extend(struct.pack("<BBB BBB BBB BBB", 253, 4, 134, 3, 1, 2, 4, 1, 2, 7, 2, 132))
            first = recs[0]
            body.extend(struct.pack(
                "<BIBBH",
                0x04,
                base_ts + int(first.get("offset_s", 0)),
                first.get("hr", 0xFF) if first.get("hr") is not None else 0xFF,
                first.get("cadence", 0xFF) if first.get("cadence") is not None else 0xFF,
                first.get("power_w", 0xFFFF) if first.get("power_w") is not None else 0xFFFF,
            ))
            # Definition for compressed records on local 3
            body.extend(struct.pack("<BBBHB", 0x43, 0, 0, 20, 3))
            body.extend(struct.pack("<BBB BBB BBB", 3, 1, 2, 4, 1, 2, 7, 2, 132))
            for r in recs[1:]:
                ts_val = base_ts + int(r.get("offset_s", 0))
                comp_hdr = 0x80 | (3 << 5) | (ts_val & 0x1F)
                body.extend(struct.pack(
                    "<BBBH",
                    comp_hdr,
                    r.get("hr", 0xFF) if r.get("hr") is not None else 0xFF,
                    r.get("cadence", 0xFF) if r.get("cadence") is not None else 0xFF,
                    r.get("power_w", 0xFFFF) if r.get("power_w") is not None else 0xFFFF,
                ))
        else:
            # Normal record (20): ts(253,4), lat(0,4), lon(1,4), hr(3,1), cad(4,1), dist(5,4), speed(6,2), power(7,2), temp(13,1)
            body.extend(struct.pack("<BBBHB", 0x43, 0, 0, 20, 9))
            body.extend(struct.pack(
                "<BBB BBB BBB BBB BBB BBB BBB BBB BBB",
                253, 4, 134,
                0, 4, 133,
                1, 4, 133,
                3, 1, 2,
                4, 1, 2,
                5, 4, 134,
                6, 2, 132,
                7, 2, 132,
                13, 1, 1,
            ))
            for r in recs:
                ts_val = base_ts + int(r.get("offset_s", 0))
                lat_raw = int(r["lat"] * (2 ** 31) / 180.0) if r.get("lat") is not None else 0x7FFFFFFF
                lon_raw = int(r["lon"] * (2 ** 31) / 180.0) if r.get("lon") is not None else 0x7FFFFFFF
                hr_raw = int(r["hr"]) if r.get("hr") is not None else 0xFF
                cad_raw = int(r["cadence"]) if r.get("cadence") is not None else 0xFF
                dist_raw = int(r["distance_m"] * 100) if r.get("distance_m") is not None else 0xFFFFFFFF
                spd_raw = int(r["speed_mps"] * 1000) if r.get("speed_mps") is not None else 0xFFFF
                pwr_raw = int(r["power_w"]) if r.get("power_w") is not None else 0xFFFF
                tmp_raw = int(r["temperature_c"]) if r.get("temperature_c") is not None else 0x7F
                body.extend(struct.pack(
                    "<BIiiBBIHHb",
                    0x03,
                    ts_val,
                    lat_raw,
                    lon_raw,
                    hr_raw,
                    cad_raw,
                    dist_raw,
                    spd_raw,
                    pwr_raw,
                    tmp_raw,
                ))

    header = struct.pack("<BBHI4s", 12, 0x10, 2100, len(body), b".FIT")
    return bytes(header + body + b"\x00\x00")


@pytest.fixture(autouse=True)
def setup_test_db():
    if TEST_DB_FILE.exists():
        try:
            TEST_DB_FILE.unlink()
        except OSError:
            pass
    init_analytics_db()
    yield
    if TEST_DB_FILE.exists():
        try:
            TEST_DB_FILE.unlink()
        except OSError:
            pass


def test_parse_fit_running_with_cadence_speed_and_gps():
    fit_bytes = _build_synthetic_fit(
        sport_id=1,       # running
        sub_sport_id=3,   # trail
        records=[
            {"offset_s": i * 60, "lat": 51.5 + i * 0.001, "lon": -0.1, "hr": 142, "cadence": 86, "distance_m": i * 180.0, "speed_mps": 3.0, "temperature_c": 16}
            for i in range(10)
        ],
    )
    parsed = _parse_fit_records(fit_bytes)
    assert len(parsed["points"]) == 10
    assert len(parsed["track"]) == 10
    assert parsed["session"]["sport_id"] == 1
    assert parsed["session"]["sub_sport_id"] == 3
    assert parsed["points"][0]["cadence"] == 86
    assert parsed["points"][0]["speed_mps"] == pytest.approx(3.0, abs=0.01)
    assert parsed["points"][0]["temperature_c"] == 16

    meta = _fit_activity_metadata(fit_bytes)
    assert meta["sport_type"] == "running"
    assert meta["sub_sport"] == "trail"
    assert meta["modality"] == "aerobic"
    assert meta["is_indoor"] is False


def test_parse_fit_cycling_with_power_laps_and_interval_promotion():
    fit_bytes = _build_synthetic_fit(
        sport_id=2,       # cycling
        sub_sport_id=6,   # indoor_cycling
        records=[
            {"offset_s": i * 30, "hr": 150 if (i % 2 == 0) else 115, "cadence": 92, "power_w": 240 if (i % 2 == 0) else 120}
            for i in range(12)
        ],
        laps=[
            {"offset_s": 0, "elapsed_s": 120, "avg_hr": 162, "max_hr": 170, "avg_power_w": 260, "intensity": 5},
            {"offset_s": 120, "elapsed_s": 60, "avg_hr": 120, "max_hr": 135, "avg_power_w": 110, "intensity": 1},
            {"offset_s": 180, "elapsed_s": 120, "avg_hr": 165, "max_hr": 172, "avg_power_w": 270, "intensity": 5},
            {"offset_s": 300, "elapsed_s": 60, "avg_hr": 118, "max_hr": 130, "avg_power_w": 105, "intensity": 1},
        ],
    )
    parsed = _parse_fit_records(fit_bytes)
    assert len(parsed["laps"]) == 4
    assert parsed["points"][0]["power_w"] == 240
    assert parsed["points"][0]["cadence"] == 92

    meta = _fit_activity_metadata(fit_bytes)
    assert meta["sport_type"] == "cycling"
    assert meta["sub_sport"] == "indoor_cycling"
    assert meta["is_indoor"] is True
    assert meta["modality"] == "interval"


def test_parse_fit_compressed_timestamps_and_sport_fallback():
    fit_bytes = _build_synthetic_fit(
        sport_id=10,      # training
        sub_sport_id=20,  # strength_training
        use_sport_msg_fallback=True,
        use_compressed_timestamps=True,
        records=[
            {"offset_s": 0, "hr": 110, "cadence": None, "power_w": None},
            {"offset_s": 25, "hr": 125, "cadence": None, "power_w": None},
            {"offset_s": 40, "hr": 132, "cadence": None, "power_w": None},  # rolls over 5-bit boundary (32s)
        ],
    )
    parsed = _parse_fit_records(fit_bytes)
    assert len(parsed["points"]) == 3
    t0 = parsed["points"][0]["timestamp"]
    assert parsed["points"][1]["timestamp"] - t0 == 25
    assert parsed["points"][2]["timestamp"] - t0 == 40
    assert parsed["session"]["sport_id"] == 10
    assert parsed["session"]["sub_sport_id"] == 20

    meta = _fit_activity_metadata(fit_bytes)
    assert meta["sport_type"] == "strength_training"
    assert meta["modality"] == "resistance"
    assert meta["is_indoor"] is True


def test_unknown_sport_variants_map_gracefully():
    assert normalize_fit_sport(250, 240) == ("other", None)
    sport, _ = normalize_garmin_type_key("mystery_hoverboard_2099")
    assert sport == "other"
    assert normalize_garmin_type_key("lap_swimming") == ("swimming", "lap_swimming")
    assert normalize_garmin_type_key("treadmill_running") == ("running", "treadmill")


def test_multi_sport_upload_parse_preview_and_legacy_walk_backward_compat(tmp_path):
    client = TestClient(app)
    user_sub = "multisport-upload-user"
    app.dependency_overrides[_require_user] = lambda: {"sub": user_sub, "email": "ms@local", "name": "MS User"}
    main.DATA_DIR = tmp_path

    # 1. Create a legacy walk directory lacking sport_type / modality in meta.json
    user_dir = _user_data_dir(user_sub)
    legacy_id = str(uuid.uuid4())
    legacy_dir = user_dir / "2026-09-01" / legacy_id
    legacy_dir.mkdir(parents=True)
    legacy_fit = _build_synthetic_fit(
        sport_id=None,
        records=[
            {"offset_s": i * 60, "lat": 51.5 + i * 0.0005, "lon": -0.1, "hr": 108, "distance_m": i * 80.0}
            for i in range(6)
        ],
        serial_number=111,
        time_created_offset=-86400,
    )
    (legacy_dir / "legacy.fit").write_bytes(legacy_fit)
    (legacy_dir / "meta.json").write_text(json.dumps({
        "id": legacy_id,
        "date": "2026-09-01",
        "name": "Legacy Morning Walk",
        "start_time": "2026-09-01T08:00:00+00:00",
    }), encoding="utf-8")

    # 2. Preview a running FIT via canonical /api/activities/parse-fit-date
    run_fit = _build_synthetic_fit(
        sport_id=1,
        sub_sport_id=2,
        records=[
            {"offset_s": i * 60, "lat": 51.5 + i * 0.001, "lon": -0.12, "hr": 145, "cadence": 88, "distance_m": i * 200.0, "speed_mps": 3.33}
            for i in range(10)
        ],
        serial_number=222,
    )
    preview_res = client.post("/api/activities/parse-fit-date", files={"file": ("run.fit", run_fit, "application/octet-stream")})
    assert preview_res.status_code == 200
    preview = preview_res.json()
    assert preview["date"] == "2026-09-10"
    assert preview["sport_type"] == "running"
    assert preview["modality"] == "aerobic"
    assert preview["is_indoor"] is False

    # 3. Upload running FIT + minimal CareLink CSV via /api/activities/upload
    csv_text = (
        "Index,Date,Time,Sensor Glucose (mmol/L),Basal Rate (U/h),Bolus Volume Delivered (U),Suspend,Auto Mode\n"
        "1,2026/09/10,08:00:00,7.8,,,,\n"
        "2,2026/09/10,08:05:00,7.2,,,,\n"
        "3,2026/09/10,08:09:00,6.6,,,,\n"
    )
    upload_res = client.post(
        "/api/activities/upload",
        data={"date": "2026-09-10", "name": "City 2k Run"},
        files=[
            ("files", ("run.fit", run_fit, "application/octet-stream")),
            ("files", ("cgm.csv", csv_text.encode("utf-8"), "text/csv")),
        ],
    )
    assert upload_res.status_code == 200
    up_data = upload_res.json()
    assert up_data["sport_type"] == "running"
    assert up_data["modality"] == "aerobic"

    # 4. Verify BOTH /api/activities and legacy /api/walks return both sessions with legacy walk defaulting to walking/aerobic
    acts_res = client.get("/api/activities")
    walks_res = client.get("/api/walks")
    assert acts_res.status_code == 200
    assert walks_res.status_code == 200
    assert len(acts_res.json()) == 2
    assert len(walks_res.json()) == 2

    by_id = {item["id"]: item for item in acts_res.json()}
    assert by_id[legacy_id]["sport_type"] == "walking"
    assert by_id[legacy_id]["modality"] == "aerobic"
    assert by_id[up_data["id"]]["sport_type"] == "running"

    # 5. Verify legacy share link works seamlessly via /api/share/{token}/analysis-data
    share_res = client.post(f"/api/walks/{legacy_id}/share-links")
    assert share_res.status_code == 200
    token = share_res.json()["token"]
    public_res = client.get(f"/api/share/{token}/analysis-data")
    assert public_res.status_code == 200
    public_body = public_res.json()
    assert public_body["payload"]["sport_type"] == "walking"
    assert public_body["payload"]["modality"] == "aerobic"


def test_garmin_auto_fetch_imports_all_sports_and_deduplicates(monkeypatch, tmp_path):
    user_sub = "multisport-garmin-user"
    main.DATA_DIR = tmp_path
    upsert_user_settings(user_sub, {"garmin_email": "multi@garmin.com"})
    data_root = _user_data_dir(user_sub)

    today_str = datetime.now(timezone.utc).date().isoformat()
    run_fit = _build_synthetic_fit(
        sport_id=1, sub_sport_id=2,
        records=[{"offset_s": i * 60, "lat": 51.5, "lon": -0.1, "hr": 145, "distance_m": i * 180.0} for i in range(4)],
        serial_number=501,
    )
    strength_fit = _build_synthetic_fit(
        sport_id=10, sub_sport_id=20,
        records=[{"offset_s": i * 60, "hr": 118} for i in range(4)],
        serial_number=502,
    )

    class MockClient:
        class ActivityDownloadFormat:
            ORIGINAL = "ORIGINAL"

        def get_activities_by_date(self, start_d, end_d):
            return [
                {
                    "activityId": "3001",
                    "activityName": "Tempo Run",
                    "activityType": {"typeKey": "running"},
                    "startTimeLocal": f"{today_str} 07:00:00",
                    "startTimeGMT": f"{today_str}T07:00:00Z",
                },
                {
                    "activityId": "3002",
                    "activityName": "Upper Body Strength",
                    "activityType": {"typeKey": "strength_training"},
                    "startTimeLocal": f"{today_str} 18:00:00",
                    "startTimeGMT": f"{today_str}T18:00:00Z",
                },
            ]

        def download_activity(self, activity_id, dl_fmt=None):
            return run_fit if str(activity_id) == "3001" else strength_fit

    from telemetry.sync_service import auto_import_garmin_workouts_for_dates, import_single_garmin_activity

    def _import_wrapper(**kwargs):
        return import_single_garmin_activity(
            find_reusable_carelink_fn=lambda *a, **kw: None,
            find_walk_dir_fn=lambda wid: main._find_walk_dir(wid, data_root),
            get_walk_analysis_data_fn=lambda wid, persist=False: main._get_walk_analysis_data(wid, persist, data_root),
            refresh_walk_analytics_fn=lambda *a, **kw: None,
            **kwargs,
        )

    first_run = auto_import_garmin_workouts_for_dates(
        client=MockClient(),
        user_sub=user_sub,
        dates=[today_str],
        data_root=data_root,
        import_single_activity_fn=_import_wrapper,
        iter_walk_dirs_fn=main._iter_walk_dirs,
        load_walk_meta_fn=main._load_walk_meta,
    )
    assert len(first_run) == 2
    assert {a["sport_type"] for a in first_run} == {"running", "strength_training"}
    assert {a["modality"] for a in first_run} == {"aerobic", "resistance"}

    # Re-running must deduplicate both activities
    second_run = auto_import_garmin_workouts_for_dates(
        client=MockClient(),
        user_sub=user_sub,
        dates=[today_str],
        data_root=data_root,
        import_single_activity_fn=_import_wrapper,
        iter_walk_dirs_fn=main._iter_walk_dirs,
        load_walk_meta_fn=main._load_walk_meta,
    )
    assert second_run == []
