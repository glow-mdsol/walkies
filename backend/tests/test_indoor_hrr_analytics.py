"""Tests for indoor non-GPS analytics, personalized %HRR intensity zones, weight_kg recovery carbs, and cache invalidation."""

from __future__ import annotations

import json
import os
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

TEST_DB_FILE = Path(__file__).resolve().parent / "test_analytics_indoor_hrr.sqlite3"
os.environ["ANALYTICS_DB_URL"] = f"sqlite:///{TEST_DB_FILE.as_posix()}"
os.environ["WALKIES_DEV_BYPASS_AUTH"] = "1"

from fastapi.testclient import TestClient
import main
from main import app, _require_user, _user_data_dir
from analytics.db import (
    get_cached_analytics_row,
    init_analytics_db,
    upsert_daily_wellness_summary,
    upsert_user_settings,
)
from analytics.models.walk_exercise import (
    _detect_ihe_bursts,
    _exercise_risk_profile,
    _insulin_stress_effect_analytics,
    _intensity_glucose_analytics,
    _stress_decoupling_analytics,
    resolve_hr_basis,
)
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


def _make_indoor_points(n: int = 20, step_s: int = 60, hrs: list[int] | None = None, powers: list[int] | None = None):
    base = datetime(2026, 9, 10, 8, 0, 0, tzinfo=timezone.utc)
    pts = []
    for i in range(n):
        dt = base + timedelta(seconds=i * step_s)
        pts.append({
            "timestamp": int(dt.timestamp()),
            "timestamp_iso": dt.isoformat(),
            "lat": None,
            "lon": None,
            "distance_m": 0.0,
            "altitude_m": None,
            "hr": hrs[i] if hrs is not None else (115 + (i % 5) * 6),
            "power_w": powers[i] if powers is not None else None,
            "cadence": 85 if powers is not None else None,
        })
    return pts


def test_indoor_power_decoupling_and_hr_drift_modes():
    # Power mode (indoor cycling without GPS distance)
    powers = [150 + (i % 4) * 30 for i in range(15)]
    hrs = [120 + (i % 4) * 10 + (12 if i >= 10 else 0) for i in range(15)]
    pts_power = _make_indoor_points(n=15, hrs=hrs, powers=powers)
    res_power = _stress_decoupling_analytics(pts_power, [])
    assert res_power["mode"] == "power"
    assert len(res_power["series"]) == 14
    assert all(row["elapsed_min"] is not None for row in res_power["series"])
    assert res_power["summary"]["score"] is not None

    # HR-drift mode (indoor strength without GPS distance or power)
    hrs_drift = [105, 106, 104, 108, 112, 118, 125, 130, 132, 135]
    pts_hr = _make_indoor_points(n=10, hrs=hrs_drift, powers=None)
    res_hr = _stress_decoupling_analytics(pts_hr, [])
    assert res_hr["mode"] == "hr_drift"
    assert len(res_hr["series"]) == 9
    assert res_hr["summary"]["score"] > 0
    assert res_hr["summary"]["elevated_minutes"] > 0


def test_indoor_insulin_stress_effect_computes_without_distance():
    pts = _make_indoor_points(n=15, hrs=[135] * 15, powers=None)
    bolus_ts = (datetime(2026, 9, 10, 7, 15, 0, tzinfo=timezone.utc)).isoformat()
    boluses = [{"timestamp": bolus_ts, "units": 4.0}]
    basis = resolve_hr_basis({"max_hr": 190, "resting_hr": 50})

    aero = _insulin_stress_effect_analytics(pts, boluses, [], hr_basis=basis, modality="aerobic")
    resist = _insulin_stress_effect_analytics(pts, boluses, [], hr_basis=basis, modality="resistance")

    assert aero["summary"]["stress_multiplier"] is not None
    assert aero["summary"]["overlap_minutes"] > 0
    assert len(aero["series"]) > 0
    assert all(r["elapsed_min"] is not None for r in aero["series"])
    # Resistance modality potentiation factor (0.70) produces smaller multiplier than aerobic (1.0)
    assert resist["summary"]["stress_multiplier"] < aero["summary"]["stress_multiplier"]


def test_hrr_basis_resolution_tanaka_wellness_and_safety_guard():
    # User explicit max_hr + resting_hr
    b_user = resolve_hr_basis({"max_hr": 190, "resting_hr": 50}, wellness_resting_hr=62)
    assert b_user["hr_max"] == 190 and b_user["hr_max_source"] == "user_max_hr"
    assert b_user["hr_rest"] == 50 and b_user["hr_rest_source"] == "user_resting_hr"
    assert b_user["thresholds_bpm"]["light_max"] == round(50 + 0.40 * 140)      # 106
    assert b_user["thresholds_bpm"]["vigorous_min"] == round(50 + 0.60 * 140)   # 134

    # Tanaka fallback from age + Garmin wellness resting_hr
    b_tanaka = resolve_hr_basis({"age": 40}, wellness_resting_hr=54.2)
    assert b_tanaka["hr_max"] == 180 and b_tanaka["hr_max_source"] == "age_tanaka"
    assert b_tanaka["hr_rest"] == 54 and b_tanaka["hr_rest_source"] == "wellness_sync"

    # Safety guard when wellness resting_hr is anomalously close to hr_max
    b_guard = resolve_hr_basis({"max_hr": 120}, wellness_resting_hr=115)
    assert b_guard["hr_max"] - b_guard["hr_rest"] >= 20
    assert b_guard["hr_rest_source"] == "default_fallback"


def test_hrr_zones_and_personalized_ihe_burst_threshold():
    basis = resolve_hr_basis({"max_hr": 200, "resting_hr": 50})  # reserve=150: <110 Light, 110-139 Mod, >=140 Vig; IHE >=170
    pts = _make_indoor_points(n=4, step_s=60, hrs=[100, 125, 155, 175])
    bg = [{"timestamp": p["timestamp_iso"], "bg": 7.5 - i * 0.2} for i, p in enumerate(pts)]
    zones = _intensity_glucose_analytics(pts, bg, hr_basis=basis)
    zone_map = {z["zone"]: z for z in zones}
    assert set(zone_map.keys()) == {"Light", "Moderate", "Vigorous"}
    assert zone_map["Light"]["minutes"] == 1.0
    assert zone_map["Moderate"]["minutes"] == 1.0
    assert zone_map["Vigorous"]["minutes"] == 1.0

    # 160 bpm is >= 85% of 175 (148.75) but < 85% of 200 (170)
    burst_pts = _make_indoor_points(n=4, step_s=15, hrs=[160, 160, 160, 120])
    assert _detect_ihe_bursts(burst_pts, max_hr_reference=175) == 1
    assert _detect_ihe_bursts(burst_pts, max_hr_reference=200) == 0


def test_weight_kg_bedtime_recovery_carbs_calculation():
    pts = _make_indoor_points(n=3, step_s=1800, hrs=[130, 132, 130])  # 1 hour
    bg = [{"timestamp": p["timestamp_iso"], "bg": 7.5} for p in pts]
    metrics = {"avg_hr": 131.0, "bg_slope_during_h": -0.8, "duration_h": 2.0}

    with_weight = _exercise_risk_profile(pts, bg, metrics, [], modality="aerobic", user_settings={"weight_kg": 75.0})
    assert with_weight["nextActivity"]["bedtime_recovery_carbs_g"] == 30
    assert "0.4 g/kg" in with_weight["nextActivity"]["bedtime_recovery_formula"]
    assert with_weight["nextActivity"]["endurance_refuel_g_per_h"] is not None

    no_weight = _exercise_risk_profile(pts, bg, metrics, [], modality="aerobic", user_settings={})
    assert no_weight["nextActivity"]["bedtime_recovery_carbs_g"] is None
    assert "0.4 g/kg" in no_weight["nextActivity"]["bedtime_recovery_formula"]


def test_physiological_settings_validation_and_cache_invalidation(tmp_path):
    client = TestClient(app)
    user_sub = "hrr-cache-user"
    app.dependency_overrides[_require_user] = lambda: {"sub": user_sub, "email": "hrr@local", "name": "HRR User"}
    main.DATA_DIR = tmp_path

    # Invalid bounds must return 400
    assert client.post("/api/user/settings", json={"age": 2}).status_code == 400
    assert client.post("/api/user/settings", json={"max_hr": 260}).status_code == 400
    assert client.post("/api/user/settings", json={"resting_hr": 20}).status_code == 400
    assert client.post("/api/user/settings", json={"weight_kg": 500}).status_code == 400
    assert client.post("/api/user/settings", json={"max_hr": 150, "resting_hr": 140}).status_code == 400

    # Seed Garmin daily wellness resting HR (52 bpm) and an indoor non-GPS strength activity
    upsert_daily_wellness_summary(user_sub, "2026-09-09", {"total_steps": 7500, "resting_hr": 52.0})
    act_id = str(uuid.uuid4())
    act_dir = _user_data_dir(user_sub) / "2026-09-10" / act_id
    act_dir.mkdir(parents=True)
    indoor_fit = _build_synthetic_fit(
        sport_id=10,
        sub_sport_id=20,
        records=[{"offset_s": i * 60, "hr": 115 + i * 2} for i in range(12)],
        serial_number=701,
    )
    (act_dir / "strength.fit").write_bytes(indoor_fit)
    csv_text = (
        "Index,Date,Time,Sensor Glucose (mmol/L),Basal Rate (U/h),Bolus Volume Delivered (U),Suspend,Auto Mode\n"
        "1,2026/09/10,07:45:00,7.4,,3.0,,\n"
        "2,2026/09/10,08:00:00,7.2,,,,\n"
        "3,2026/09/10,08:11:00,7.5,,,,\n"
    )
    (act_dir / "cgm.csv").write_text(csv_text, encoding="utf-8")
    (act_dir / "meta.json").write_text(json.dumps({
        "id": act_id,
        "date": "2026-09-10",
        "name": "Indoor Strength",
        "start_time": "2026-09-10T08:00:00+00:00",
        "sport_type": "strength_training",
        "sub_sport": "strength_training",
        "modality": "resistance",
        "modality_auto": "resistance",
        "modality_source": "auto",
        "is_indoor": True,
    }), encoding="utf-8")

    # Initial analysis draws resting_hr=52 from daily_wellness_summaries
    res1 = client.get(f"/api/activities/{act_id}/analysis-data")
    assert res1.status_code == 200
    body1 = res1.json()
    p1 = body1["payload"]
    assert p1["is_indoor"] is True
    assert p1["xAxisMode"] == "time"
    assert p1["mapTrack"] == []
    assert p1["weather"] == []
    assert p1["hrBasis"]["hr_rest"] == 52
    assert p1["hrBasis"]["hr_rest_source"] == "wellness_sync"
    assert p1["stressAnalytics"]["mode"] == "hr_drift"
    assert p1["insulinStressEffect"]["summary"]["stress_multiplier"] is not None
    hash1 = get_cached_analytics_row(act_id)["source_hash"]

    # Update physiological settings -> must change hash and recompute immediately
    upd = client.post("/api/user/settings", json={"max_hr": 195, "resting_hr": 48, "weight_kg": 80.0})
    assert upd.status_code == 200

    res2 = client.get(f"/api/activities/{act_id}/analysis-data")
    assert res2.status_code == 200
    p2 = res2.json()["payload"]
    assert p2["hrBasis"]["hr_max"] == 195
    assert p2["hrBasis"]["hr_max_source"] == "user_max_hr"
    assert p2["hrBasis"]["hr_rest"] == 48
    assert p2["hrBasis"]["hr_rest_source"] == "user_resting_hr"
    assert p2["riskProfile"]["nextActivity"]["bedtime_recovery_carbs_g"] == 32
    hash2 = get_cached_analytics_row(act_id)["source_hash"]
    assert hash2 != hash1


def test_missing_hr_telemetry_edge_case(tmp_path):
    client = TestClient(app)
    user_sub = "no-hr-user"
    app.dependency_overrides[_require_user] = lambda: {"sub": user_sub, "email": "nohr@local", "name": "NoHR"}
    main.DATA_DIR = tmp_path

    act_id = str(uuid.uuid4())
    act_dir = _user_data_dir(user_sub) / "2026-09-10" / act_id
    act_dir.mkdir(parents=True)
    no_hr_fit = _build_synthetic_fit(
        sport_id=11,
        records=[
            {"offset_s": i * 60, "lat": 51.5 + i * 0.0004, "lon": -0.1, "hr": None, "distance_m": i * 75.0}
            for i in range(6)
        ],
        serial_number=801,
    )
    (act_dir / "walk.fit").write_bytes(no_hr_fit)
    (act_dir / "meta.json").write_text(json.dumps({
        "id": act_id,
        "date": "2026-09-10",
        "name": "Phone Walk No HR",
        "start_time": "2026-09-10T08:00:00+00:00",
        "sport_type": "walking",
        "modality": "aerobic",
    }), encoding="utf-8")

    res = client.get(f"/api/activities/{act_id}/analysis-data")
    assert res.status_code == 200
    p = res.json()["payload"]
    assert p["hrAvailable"] is False
    assert p["intensityAnalytics"] == []
    assert p["xAxisMode"] == "distance"
