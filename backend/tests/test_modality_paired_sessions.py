"""Tests for modality-aware glycemic risk, paired session order detection, library filtering, and modality overrides."""

from __future__ import annotations

import json
import os
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

TEST_DB_FILE = Path(__file__).resolve().parent / "test_analytics_modality_paired.sqlite3"
os.environ["ANALYTICS_DB_URL"] = f"sqlite:///{TEST_DB_FILE.as_posix()}"
os.environ["WALKIES_DEV_BYPASS_AUTH"] = "1"

from fastapi.testclient import TestClient
import main
from main import app, _require_user, _user_data_dir
from analytics.db import init_analytics_db, upsert_user_settings
from analytics.models.walk_exercise import _exercise_risk_profile, detect_paired_sessions
from tests.test_multi_sport_parsing import _build_synthetic_fit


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


def _sample_pts():
    base = datetime(2026, 9, 10, 9, 0, 0, tzinfo=timezone.utc)
    return [
        {
            "timestamp": int((base + timedelta(minutes=m)).timestamp()),
            "timestamp_iso": (base + timedelta(minutes=m)).isoformat(),
            "hr": 125,
            "distance_m": float(m * 100),
            "lat": None,
            "lon": None,
        }
        for m in (0, 30, 60)
    ]


def test_modality_specific_risk_profiles_and_regimen_adaptation():
    pts = _sample_pts()
    bg = [{"timestamp": pts[0]["timestamp_iso"], "bg": 7.8}, {"timestamp": pts[-1]["timestamp_iso"], "bg": 7.0}]
    metrics = {"avg_hr": 125.0, "bg_slope_during_h": -0.8, "duration_h": 1.0}

    aero = _exercise_risk_profile(pts, bg, metrics, [], modality="aerobic", user_settings={"user_type": "diabetic_closed_loop"})
    inter = _exercise_risk_profile(pts, bg, metrics, [], modality="interval", user_settings={"user_type": "diabetic_closed_loop"})
    resist = _exercise_risk_profile(pts, bg, metrics, [], modality="resistance", user_settings={"user_type": "diabetic_closed_loop"})

    # All include non-diagnostic disclaimer and nextWalk/nextActivity parity
    for prof in (aero, inter, resist):
        assert "not medical advice" in prof["disclaimer"].lower()
        assert prof["nextWalk"] == prof["nextActivity"]

    # Aerobic requires larger reductions & higher carbs than resistance
    assert aero["nextActivity"]["bolus_reduction_pct"] > resist["nextActivity"]["bolus_reduction_pct"]
    assert aero["nextActivity"]["carbs_per_hour_g"] > resist["nextActivity"]["carbs_per_hour_g"]
    assert aero["nextActivity"]["basal_reduction_pct"] > resist["nextActivity"]["basal_reduction_pct"]
    assert "resistance" in resist["modality_summary"].lower()
    assert "interval" in inter["modality_summary"].lower()

    # Non-insulin lifestyle & non-diabetic regimens suppress insulin dosing reductions
    t2d = _exercise_risk_profile(pts, bg, metrics, [], modality="aerobic", user_settings={"user_type": "diabetic_lifestyle"})
    assert t2d["nextActivity"]["bolus_reduction_pct"] is None
    assert t2d["nextActivity"]["basal_reduction_pct"] is None
    assert "postprandial" in t2d["nextActivity"]["regimen_guidance"].lower()

    athlete = _exercise_risk_profile(pts, bg, metrics, [], modality="aerobic", user_settings={"user_type": "non_diabetic_cgm"})
    assert athlete["nextActivity"]["bolus_reduction_pct"] is None
    assert "carbohydrate availability" in athlete["nextActivity"]["regimen_guidance"].lower()


def test_paired_session_order_detection_rules():
    acts = [
        {
            "id": "a1",
            "name": "Gym Lift",
            "start_time": "2026-09-10T07:00:00+00:00",
            "end_time": "2026-09-10T07:45:00+00:00",
            "sport_type": "strength_training",
            "modality": "resistance",
            "bg_delta": 0.3,
        },
        {
            "id": "a2",
            "name": "Easy Run",
            "start_time": "2026-09-10T08:00:00+00:00",
            "end_time": "2026-09-10T08:40:00+00:00",
            "sport_type": "running",
            "modality": "aerobic",
            "bg_delta": -1.1,
        },
        {
            "id": "a3",
            "name": "Evening Walk",
            "start_time": "2026-09-10T18:00:00+00:00",
            "end_time": "2026-09-10T18:30:00+00:00",
            "sport_type": "walking",
            "modality": "aerobic",
            "bg_delta": -0.6,
        },
    ]
    pairs = detect_paired_sessions(acts, max_gap_minutes=60)
    assert len(pairs) == 1
    p = pairs[0]
    assert p["first_activity_id"] == "a1"
    assert p["second_activity_id"] == "a2"
    assert p["gap_minutes"] == 15.0
    assert p["order_pattern"] == "resistance_before_aerobic"
    assert "Yardley" in p["clinical_note"]
    assert p["combined_bg_delta_mmol"] == pytest.approx(-0.8, abs=0.01)

    # Reverse ordering -> aerobic_before_resistance
    reversed_acts = [
        {**acts[1], "start_time": "2026-09-10T07:00:00+00:00", "end_time": "2026-09-10T07:40:00+00:00"},
        {**acts[0], "start_time": "2026-09-10T07:55:00+00:00", "end_time": "2026-09-10T08:40:00+00:00"},
    ]
    rev_pairs = detect_paired_sessions(reversed_acts, max_gap_minutes=60)
    assert len(rev_pairs) == 1
    assert rev_pairs[0]["order_pattern"] == "aerobic_before_resistance"


def test_library_filtering_modality_override_paired_daily_and_tenant_isolation(tmp_path):
    client = TestClient(app)
    user_a = "filter-user-a"
    user_b = "filter-user-b"
    main.DATA_DIR = tmp_path

    def _seed_activity(user_sub: str, date_str: str, name: str, sport_id: int, sub_sport_id: int | None, offset_base_s: int, serial: int):
        aid = str(uuid.uuid4())
        adir = _user_data_dir(user_sub) / date_str / aid
        adir.mkdir(parents=True)
        fit_bytes = _build_synthetic_fit(
            sport_id=sport_id,
            sub_sport_id=sub_sport_id,
            records=[{"offset_s": i * 60, "hr": 122} for i in range(15)],
            serial_number=serial,
            time_created_offset=offset_base_s,
        )
        (adir / "act.fit").write_bytes(fit_bytes)
        st = datetime(2026, 9, 10, 8, 0, 0, tzinfo=timezone.utc) + timedelta(seconds=offset_base_s)
        et = st + timedelta(minutes=14)
        sport_map = {0: ("other", "mixed"), 1: ("running", "aerobic"), 10: ("strength_training", "resistance")}
        sp, mod = sport_map.get(sport_id, ("other", "mixed"))
        (adir / "meta.json").write_text(json.dumps({
            "id": aid,
            "date": date_str,
            "name": name,
            "start_time": st.isoformat(),
            "end_time": et.isoformat(),
            "sport_type": sp,
            "modality": mod,
            "modality_auto": mod,
            "modality_source": "auto",
            "is_indoor": True,
        }), encoding="utf-8")
        return aid

    # Seed 2 back-to-back activities on 2026-09-10 for user_a:
    # 08:00-08:14 "Generic Gym" (other/mixed), then 08:25-08:39 "Treadmill Run" (running/aerobic) -> 11 min gap
    gym_id = _seed_activity(user_a, "2026-09-10", "Generic Gym", 0, None, 0, 901)
    run_id = _seed_activity(user_a, "2026-09-10", "Treadmill Run", 1, 1, 25 * 60, 902)
    other_user_id = _seed_activity(user_b, "2026-09-10", "User B Run", 1, 2, 0, 903)

    app.dependency_overrides[_require_user] = lambda: {"sub": user_a, "email": "a@local", "name": "User A"}

    # 1. Library filtering by sport_type and modality
    all_acts = client.get("/api/activities").json()
    assert len(all_acts) == 2

    only_running = client.get("/api/activities?sport_type=running").json()
    assert [a["id"] for a in only_running] == [run_id]

    only_mixed = client.get("/api/activities?modality=mixed").json()
    assert [a["id"] for a in only_mixed] == [gym_id]

    # 2. Invalid modality rejected (400), cross-tenant rejected (404)
    assert client.post(f"/api/activities/{gym_id}/modality", json={"modality": "teleportation"}).status_code == 400
    assert client.post(f"/api/activities/{other_user_id}/modality", json={"modality": "resistance"}).status_code == 404

    # 3. Override "Generic Gym" from mixed -> resistance via POST /api/activities/{id}/modality
    ov_res = client.post(f"/api/activities/{gym_id}/modality", json={"modality": "resistance"})
    assert ov_res.status_code == 200
    ov = ov_res.json()
    assert ov["modality"] == "resistance"
    assert ov["modality_override"] == "resistance"
    assert ov["modality_source"] == "override"
    assert ov["analytics_recomputed"] is True

    # Filter now finds gym_id under modality=resistance
    only_res = client.get("/api/activities?modality=resistance").json()
    assert [a["id"] for a in only_res] == [gym_id]

    # 4. Single-activity AND daily views now both detect resistance_before_aerobic!
    act_analysis = client.get(f"/api/activities/{run_id}/analysis-data").json()
    paired_act = act_analysis["payload"]["pairedSessions"]
    assert len(paired_act) == 1
    assert paired_act[0]["order_pattern"] == "resistance_before_aerobic"

    daily_res = client.get("/api/daily/2026-09-10/analysis")
    assert daily_res.status_code == 200
    daily_body = daily_res.json()
    assert len(daily_body["paired_sessions"]) == 1
    assert daily_body["paired_sessions"][0]["order_pattern"] == "resistance_before_aerobic"
    assert len(daily_body["linked_activities"]) == 2

    # 5. Reset modality override back to "auto"
    reset_res = client.post(f"/api/walks/{gym_id}/modality", json={"modality": "auto"})
    assert reset_res.status_code == 200
    assert reset_res.json()["modality"] == "mixed"
    assert reset_res.json()["modality_override"] is None
    assert reset_res.json()["modality_source"] == "auto"
