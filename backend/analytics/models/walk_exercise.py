"""Activity-level physiological, glycemic, stress decoupling, %HRR, modality risk, and paired-session analytics."""

from __future__ import annotations

import math
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable

from analytics.models.weather_routes import (
    _compute_route_fingerprint,
    _compute_route_series,
    _fetch_open_meteo_weather,
    _haversine_km,
    _weather_effort_analytics,
    _weather_interp,
    _weather_metrics,
)
from telemetry.activity_types import (
    cadence_unit_for_sport,
    classify_modality,
    detect_is_indoor,
    normalize_fit_sport,
)
from telemetry.walk_parsers import (
    FIT_EPOCH,
    _parse_carelink_csv,
    _parse_fit_records,
    _parse_gpx_track,
    _smartguard_summary,
)

BG_CONTEXT_WINDOW = timedelta(minutes=30)

CLINICAL_DISCLAIMER = (
    "Informational retrospective decision-support only; not medical advice or a dosing prescription. "
    "Consult your diabetes care team before modifying insulin therapy or exercise protocols."
)

MODALITY_POTENTIATION_FACTORS: dict[str, float] = {
    "aerobic": 1.0,
    "interval": 0.85,
    "resistance": 0.70,
    "mixed": 0.85,
}


def resolve_hr_basis(
    user_settings: dict | None = None,
    wellness_resting_hr: float | None = None,
) -> dict:
    """Resolve personalized Karvonen Heart Rate Reserve (%HRR) parameters with transparent provenance.

    Precedence:
    - hr_max: user_settings.max_hr -> Tanaka (208 - 0.7 * age) -> conservative 175 bpm fallback.
    - hr_rest: user_settings.resting_hr -> recent daily_wellness_summaries.resting_hr -> 60 bpm fallback.
    - Guard: enforce hr_max - hr_rest >= 20 bpm to prevent extreme %HRR distortion.
    """
    settings = user_settings or {}

    hr_max: int
    hr_max_source: str
    raw_max = settings.get("max_hr")
    raw_age = settings.get("age")
    if raw_max is not None:
        hr_max = int(round(float(raw_max)))
        hr_max_source = "user_max_hr"
    elif raw_age is not None:
        hr_max = int(round(208.0 - 0.7 * float(raw_age)))
        hr_max_source = "age_tanaka"
    else:
        hr_max = 175
        hr_max_source = "default_fallback"

    hr_rest: int
    hr_rest_source: str
    raw_rest = settings.get("resting_hr")
    if raw_rest is not None:
        hr_rest = int(round(float(raw_rest)))
        hr_rest_source = "user_resting_hr"
    elif wellness_resting_hr is not None and 30.0 <= float(wellness_resting_hr) <= 120.0:
        hr_rest = int(round(float(wellness_resting_hr)))
        hr_rest_source = "wellness_sync"
    else:
        hr_rest = 60
        hr_rest_source = "default_fallback"

    # Safety guard if an anomalous synced wellness resting_hr is too close to hr_max
    if hr_max - hr_rest < 20:
        hr_rest = max(30, min(60, hr_max - 40))
        hr_rest_source = "default_fallback"

    hr_reserve = max(20, hr_max - hr_rest)
    light_max = int(round(hr_rest + 0.40 * hr_reserve))
    vigorous_min = int(round(hr_rest + 0.60 * hr_reserve))
    ihe_burst_min = int(round(0.85 * hr_max))

    return {
        "method": "karvonen_hrr",
        "hr_max": hr_max,
        "hr_max_source": hr_max_source,
        "hr_rest": hr_rest,
        "hr_rest_source": hr_rest_source,
        "hr_reserve": hr_reserve,
        "thresholds_bpm": {
            "light_max": light_max,
            "moderate_min": light_max,
            "moderate_max": vigorous_min,
            "vigorous_min": vigorous_min,
            "ihe_burst_min": ihe_burst_min,
        },
    }


def _hrr_pct(hr: float, hr_basis: dict) -> float:
    return ((float(hr) - float(hr_basis["hr_rest"])) / float(hr_basis["hr_reserve"])) * 100.0


def _ts_to_dist_km(ts_secs: float, dist_pairs: list[tuple[float, float]]) -> float | None:
    """Linearly interpolate distance_km for a POSIX timestamp from sorted (ts, dist_km) pairs."""
    if not dist_pairs:
        return None
    if ts_secs <= dist_pairs[0][0]:
        return dist_pairs[0][1]
    if ts_secs >= dist_pairs[-1][0]:
        return dist_pairs[-1][1]
    lo, hi = 0, len(dist_pairs) - 1
    while lo < hi - 1:
        mid = (lo + hi) // 2
        if dist_pairs[mid][0] <= ts_secs:
            lo = mid
        else:
            hi = mid
    t0, d0 = dist_pairs[lo]
    t1, d1 = dist_pairs[hi]
    frac = (ts_secs - t0) / (t1 - t0) if t1 != t0 else 0.0
    return d0 + frac * (d1 - d0)


def _window_filter(points: list[dict], start_dt: datetime | None, end_dt: datetime | None, key: str) -> list[dict]:
    if start_dt is None or end_dt is None:
        return points
    filtered = []
    for point in points:
        try:
            ts = datetime.fromisoformat(point[key])
        except (KeyError, ValueError):
            continue
        if start_dt <= ts <= end_dt:
            filtered.append(point)
    return filtered


def _summary_metrics(
    activity_points: list[dict],
    bg_points: list[dict],
    bolus_events: list[dict],
    user_settings: dict | None = None,
    session_meta: dict | None = None,
) -> dict:
    settings = user_settings or {}
    target_low = float(settings.get("target_low_mmol") or 4.0)
    target_high = float(settings.get("target_high_mmol") or 8.0)
    hypo_thresh = float(settings.get("hypo_threshold_mmol") or 3.9)
    session = session_meta or {}

    if not activity_points:
        return {
            "distance_km": (session["total_distance_m"] / 1000.0) if session.get("total_distance_m") is not None else None,
            "duration_h": (session["total_elapsed_time_s"] / 3600.0) if session.get("total_elapsed_time_s") is not None else None,
            "avg_hr": float(session["avg_hr"]) if session.get("avg_hr") is not None else None,
            "max_hr_observed": float(session["max_hr"]) if session.get("max_hr") is not None else None,
            "avg_power_w": float(session["avg_power_w"]) if session.get("avg_power_w") is not None else None,
            "max_power_w": float(session["max_power_w"]) if session.get("max_power_w") is not None else None,
            "avg_cadence": float(session["avg_cadence"]) if session.get("avg_cadence") is not None else None,
            "bg_delta": None,
            "tir_pct": None,
            "hypos": 0,
            "bolus_units": sum(item["units"] for item in bolus_events),
        }

    distances = [p["distance_m"] for p in activity_points if p.get("distance_m") is not None]
    distance_km = None
    if distances:
        distance_km = (max(distances) - min(distances)) / 1000.0
    elif session.get("total_distance_m") is not None:
        distance_km = float(session["total_distance_m"]) / 1000.0

    start_dt = datetime.fromisoformat(activity_points[0]["timestamp_iso"])
    end_dt = datetime.fromisoformat(activity_points[-1]["timestamp_iso"])
    duration_h = max((end_dt - start_dt).total_seconds(), 0) / 3600.0
    if duration_h <= 0 and session.get("total_elapsed_time_s"):
        duration_h = float(session["total_elapsed_time_s"]) / 3600.0

    hr_values = [float(p["hr"]) for p in activity_points if p.get("hr") is not None]
    avg_hr = (sum(hr_values) / len(hr_values)) if hr_values else (float(session["avg_hr"]) if session.get("avg_hr") is not None else None)
    max_hr_obs = max(hr_values) if hr_values else (float(session["max_hr"]) if session.get("max_hr") is not None else None)

    power_values = [float(p["power_w"]) for p in activity_points if p.get("power_w") is not None and float(p["power_w"]) > 0]
    avg_power_w = round(sum(power_values) / len(power_values), 1) if power_values else (float(session["avg_power_w"]) if session.get("avg_power_w") is not None else None)
    max_power_w = round(max(power_values), 1) if power_values else (float(session["max_power_w"]) if session.get("max_power_w") is not None else None)

    cadence_values = [float(p["cadence"]) for p in activity_points if p.get("cadence") is not None and float(p["cadence"]) > 0]
    avg_cadence = round(sum(cadence_values) / len(cadence_values), 1) if cadence_values else (float(session["avg_cadence"]) if session.get("avg_cadence") is not None else None)

    window_bg = []
    for point in bg_points:
        ts = datetime.fromisoformat(point["timestamp"])
        if start_dt <= ts <= end_dt:
            window_bg.append(point["bg"])

    bg_delta = None
    if len(window_bg) >= 2:
        bg_delta = window_bg[-1] - window_bg[0]

    in_range = [v for v in window_bg if target_low <= v <= target_high]
    tir_pct = (len(in_range) / len(window_bg) * 100.0) if window_bg else None
    hypos = sum(1 for v in window_bg if v <= hypo_thresh)

    bolus_total = 0.0
    for bolus in bolus_events:
        ts = datetime.fromisoformat(bolus["timestamp"])
        if start_dt <= ts <= end_dt:
            bolus_total += bolus["units"]

    return {
        "distance_km": distance_km,
        "duration_h": duration_h,
        "avg_hr": avg_hr,
        "max_hr_observed": max_hr_obs,
        "avg_power_w": avg_power_w,
        "max_power_w": max_power_w,
        "avg_cadence": avg_cadence,
        "bg_delta": bg_delta,
        "tir_pct": tir_pct,
        "hypos": hypos,
        "bolus_units": bolus_total,
    }


def _build_telemetry_summary(
    activity_points: list[dict],
    metrics: dict,
    sport_type: str,
    session_meta: dict | None = None,
    laps: list[dict] | None = None,
) -> dict:
    session = session_meta or {}
    dist_km = metrics.get("distance_km")
    dur_h = metrics.get("duration_h")

    speed_vals = [float(p["speed_mps"]) for p in activity_points if p.get("speed_mps") is not None and float(p["speed_mps"]) > 0]
    avg_speed_kph = None
    if speed_vals:
        avg_speed_kph = round((sum(speed_vals) / len(speed_vals)) * 3.6, 2)
    elif dist_km is not None and dist_km > 0.05 and dur_h is not None and dur_h > 0:
        avg_speed_kph = round(dist_km / dur_h, 2)

    avg_pace_min_km = None
    if avg_speed_kph is not None and avg_speed_kph > 0.2:
        avg_pace_min_km = round(60.0 / avg_speed_kph, 2)

    cadence_vals = [float(p["cadence"]) for p in activity_points if p.get("cadence") is not None and float(p["cadence"]) > 0]
    max_cadence = round(max(cadence_vals), 1) if cadence_vals else (float(session["max_cadence"]) if session.get("max_cadence") is not None else None)
    avg_cadence = metrics.get("avg_cadence")
    cadence_unit = cadence_unit_for_sport(sport_type) if (avg_cadence is not None or max_cadence is not None) else None

    return {
        "avg_pace_min_km": avg_pace_min_km,
        "avg_speed_kph": avg_speed_kph,
        "avg_power_w": metrics.get("avg_power_w"),
        "max_power_w": metrics.get("max_power_w"),
        "avg_cadence": avg_cadence,
        "max_cadence": max_cadence,
        "cadence_unit": cadence_unit,
        "lap_count": len(laps) if laps else 0,
        "total_calories": session.get("total_calories"),
    }


def _bg_slope_per_hour(bg_values: list[tuple[datetime, float]]) -> float | None:
    if len(bg_values) < 2:
        return None
    start_dt, start_bg = bg_values[0]
    end_dt, end_bg = bg_values[-1]
    duration_h = (end_dt - start_dt).total_seconds() / 3600.0
    if duration_h <= 0:
        return None
    return (end_bg - start_bg) / duration_h


def _phase_glucose_analytics(activity_points: list[dict], bg_points: list[dict]) -> dict:
    if not activity_points:
        return {"phases": [], "during_slope_per_hour": None}

    walk_start = datetime.fromisoformat(activity_points[0]["timestamp_iso"])
    walk_end = datetime.fromisoformat(activity_points[-1]["timestamp_iso"])
    phase_defs = [
        ("pre", "Pre (60m)", walk_start - timedelta(minutes=60), walk_start),
        ("during", "During Activity", walk_start, walk_end),
        ("post", "Post (120m)", walk_end, walk_end + timedelta(minutes=120)),
    ]

    all_bg: list[tuple[datetime, float]] = []
    for point in bg_points:
        try:
            point_dt = datetime.fromisoformat(point["timestamp"])
            point_bg = float(point["bg"])
        except (KeyError, ValueError, TypeError):
            continue
        all_bg.append((point_dt, point_bg))

    phases = []
    for key, label, start_dt, end_dt in phase_defs:
        phase_bg = [(ts, bg) for ts, bg in all_bg if start_dt <= ts <= end_dt]
        slope = _bg_slope_per_hour(phase_bg)
        delta = (phase_bg[-1][1] - phase_bg[0][1]) if len(phase_bg) >= 2 else None
        phases.append({
            "key": key,
            "label": label,
            "count": len(phase_bg),
            "delta": delta,
            "slope_per_hour": slope,
        })

    during = next((p for p in phases if p["key"] == "during"), None)
    return {
        "phases": phases,
        "during_slope_per_hour": during["slope_per_hour"] if during else None,
    }


def _interp_bg(ts_unix: float, bg_pairs: list[tuple[float, float]]) -> float | None:
    if not bg_pairs:
        return None
    if ts_unix <= bg_pairs[0][0]:
        return bg_pairs[0][1]
    if ts_unix >= bg_pairs[-1][0]:
        return bg_pairs[-1][1]

    lo, hi = 0, len(bg_pairs) - 1
    while lo < hi - 1:
        mid = (lo + hi) // 2
        if bg_pairs[mid][0] <= ts_unix:
            lo = mid
        else:
            hi = mid
    t0, b0 = bg_pairs[lo]
    t1, b1 = bg_pairs[hi]
    if t1 == t0:
        return b0
    frac = (ts_unix - t0) / (t1 - t0)
    return b0 + frac * (b1 - b0)


def _hr_zone_label(hr: float, hr_basis: dict | None = None) -> str:
    """Classify heart rate into ACSM Karvonen %HRR zone (Light <40%, Moderate 40-59%, Vigorous >=60%)."""
    basis = hr_basis or resolve_hr_basis()
    pct = _hrr_pct(hr, basis)
    if pct < 40.0:
        return "Light"
    if pct < 60.0:
        return "Moderate"
    return "Vigorous"


def _intensity_glucose_analytics(
    activity_points: list[dict],
    bg_points: list[dict],
    hr_basis: dict | None = None,
) -> list[dict]:
    basis = hr_basis or resolve_hr_basis()
    thresholds = basis["thresholds_bpm"]
    zone_defs = [
        ("Light", "Light (<40% HRR)", "<40%", f"<{thresholds['light_max']} bpm"),
        (
            "Moderate",
            "Moderate (40–59% HRR)",
            "40–59%",
            f"{thresholds['moderate_min']}–{max(thresholds['moderate_min'], thresholds['vigorous_min'] - 1)} bpm",
        ),
        ("Vigorous", "Vigorous (>=60% HRR)", ">=60%", f">={thresholds['vigorous_min']} bpm"),
    ]
    zone_stats = {
        z[0]: {"minutes": 0.0, "bg_values": [], "points": [], "hr_samples": 0}
        for z in zone_defs
    }

    bg_pairs: list[tuple[float, float]] = []
    for point in bg_points:
        try:
            ts = datetime.fromisoformat(point["timestamp"]).timestamp()
            bg = float(point["bg"])
        except (KeyError, ValueError, TypeError):
            continue
        bg_pairs.append((ts, bg))
    bg_pairs.sort(key=lambda x: x[0])

    walk_points: list[tuple[float, float]] = []
    for point in activity_points:
        if point.get("hr") is None:
            continue
        try:
            ts = datetime.fromisoformat(point["timestamp_iso"]).timestamp()
            hr = float(point["hr"])
        except (KeyError, ValueError, TypeError):
            continue
        walk_points.append((ts, hr))
    walk_points.sort(key=lambda x: x[0])

    if not walk_points:
        return []

    for idx, (ts, hr) in enumerate(walk_points):
        zone = _hr_zone_label(hr, basis)
        zone_stats[zone]["hr_samples"] += 1
        bg_val = _interp_bg(ts, bg_pairs) if bg_pairs else None
        if bg_val is not None:
            zone_stats[zone]["bg_values"].append(bg_val)
            zone_stats[zone]["points"].append((ts, bg_val))

        if idx < len(walk_points) - 1:
            dt_mins = max((walk_points[idx + 1][0] - ts) / 60.0, 0.0)
            zone_stats[zone]["minutes"] += dt_mins

    total_mins = sum(s["minutes"] for s in zone_stats.values())
    results = []
    for zone, label, hrr_range, bpm_range in zone_defs:
        stat = zone_stats[zone]
        vals = stat["bg_values"]
        bg_std = None
        if len(vals) >= 2:
            mean = sum(vals) / len(vals)
            bg_std = math.sqrt(sum((v - mean) ** 2 for v in vals) / len(vals))

        zone_slope = _bg_slope_per_hour([
            (datetime.fromtimestamp(ts, tz=timezone.utc), bg)
            for ts, bg in stat["points"]
        ])
        pct_time = round((stat["minutes"] / total_mins) * 100.0, 1) if total_mins > 0 else 0.0

        results.append({
            "zone": zone,
            "label": label,
            "hrr_range": hrr_range,
            "bpm_range": bpm_range,
            "minutes": round(stat["minutes"], 2),
            "pct_time": pct_time,
            "samples": len(vals) if vals else stat["hr_samples"],
            "bg_std": bg_std,
            "bg_slope_per_hour": zone_slope,
        })
    return results


def _stress_decoupling_analytics(
    activity_points: list[dict],
    weather_points: list[dict],
    hr_basis: dict | None = None,
) -> dict:
    """Compute cardiac decoupling / strain across outdoor distance, indoor power, or indoor HR-drift modes."""
    empty_result = {
        "mode": None,
        "series": [],
        "episodes": [],
        "summary": {
            "score": None,
            "band": None,
            "elevated_minutes": None,
            "elevated_pct": None,
            "max_residual_bpm": None,
        },
        "defaults": {"smoothing_points": 5, "threshold_bpm": 8.0},
    }
    if len(activity_points) < 3:
        return empty_result

    activity_start_ts = float(activity_points[0]["timestamp"])
    weather_pairs: list[tuple[float, dict]] = []
    for row in weather_points:
        try:
            ts = datetime.fromisoformat(row["timestamp"]).timestamp()
        except (KeyError, ValueError):
            continue
        weather_pairs.append((ts, row))
    weather_pairs.sort(key=lambda x: x[0])

    # Mode 1: Outdoor / distance-based effort regression
    dist_samples: list[dict] = []
    for i in range(1, len(activity_points)):
        prev = activity_points[i - 1]
        curr = activity_points[i]

        if prev.get("timestamp") is None or curr.get("timestamp") is None:
            continue
        if prev.get("hr") is None or curr.get("hr") is None:
            continue

        dt_s = float(curr["timestamp"]) - float(prev["timestamp"])
        if dt_s <= 0 or dt_s > 120:
            continue

        dist_m = None
        if prev.get("distance_m") is not None and curr.get("distance_m") is not None:
            delta_m = float(curr["distance_m"]) - float(prev["distance_m"])
            if delta_m > 0:
                dist_m = delta_m
        if dist_m is None and prev.get("lat") is not None and prev.get("lon") is not None and curr.get("lat") is not None and curr.get("lon") is not None:
            dist_m = _haversine_km(float(prev["lat"]), float(prev["lon"]), float(curr["lat"]), float(curr["lon"])) * 1000.0
        if dist_m is None or dist_m <= 0:
            continue

        speed_kph = (dist_m / dt_s) * 3.6
        if speed_kph <= 0:
            continue

        grade_pct = 0.0
        if prev.get("altitude_m") is not None and curr.get("altitude_m") is not None and dist_m >= 20.0:
            grade_pct = ((float(curr["altitude_m"]) - float(prev["altitude_m"])) / dist_m) * 100.0
            grade_pct = max(-12.0, min(12.0, grade_pct))

        mid_ts = (float(prev["timestamp"]) + float(curr["timestamp"])) / 2.0
        wx = _weather_interp(mid_ts, weather_pairs) if weather_pairs else None
        apparent_c = float(wx["apparent_c"]) if wx is not None and wx.get("apparent_c") is not None else None

        heat_load = max((apparent_c or 18.0) - 18.0, 0.0)
        uphill_load = max(grade_pct, 0.0)
        effort_index = speed_kph + (0.7 * uphill_load) + (0.25 * heat_load)

        hr = float(curr["hr"])
        distance_km = (float(curr["distance_m"]) / 1000.0) if curr.get("distance_m") is not None else None
        elapsed_min = round((float(curr["timestamp"]) - activity_start_ts) / 60.0, 2)
        dist_samples.append({
            "timestamp": curr["timestamp_iso"],
            "distance_km": distance_km,
            "elapsed_min": elapsed_min,
            "hr": hr,
            "effort_index": effort_index,
            "dt_s": dt_s,
        })

    mode = "distance"
    samples = dist_samples

    # Mode 2: Indoor power-based effort regression (cycling / rowing with power meter)
    if len(samples) < 8:
        power_samples: list[dict] = []
        for i in range(1, len(activity_points)):
            prev = activity_points[i - 1]
            curr = activity_points[i]
            if prev.get("timestamp") is None or curr.get("timestamp") is None or curr.get("hr") is None:
                continue
            if curr.get("power_w") is None or float(curr["power_w"]) <= 0:
                continue
            dt_s = float(curr["timestamp"]) - float(prev["timestamp"])
            if dt_s <= 0 or dt_s > 180:
                continue
            elapsed_min = round((float(curr["timestamp"]) - activity_start_ts) / 60.0, 2)
            distance_km = (float(curr["distance_m"]) / 1000.0) if curr.get("distance_m") is not None else None
            power_samples.append({
                "timestamp": curr["timestamp_iso"],
                "distance_km": distance_km,
                "elapsed_min": elapsed_min,
                "hr": float(curr["hr"]),
                "effort_index": float(curr["power_w"]),
                "dt_s": dt_s,
            })
        if len(power_samples) >= 8:
            mode = "power"
            samples = power_samples

    # Mode 3: Indoor HR-drift time-indexed strain (strength, HIIT, yoga, indoor cardio without distance/power)
    if len(samples) < 8:
        hr_samples: list[dict] = []
        for i in range(1, len(activity_points)):
            prev = activity_points[i - 1]
            curr = activity_points[i]
            if prev.get("timestamp") is None or curr.get("timestamp") is None or curr.get("hr") is None:
                continue
            dt_s = float(curr["timestamp"]) - float(prev["timestamp"])
            if dt_s <= 0 or dt_s > 180:
                continue
            elapsed_min = round((float(curr["timestamp"]) - activity_start_ts) / 60.0, 2)
            distance_km = (float(curr["distance_m"]) / 1000.0) if curr.get("distance_m") is not None else None
            hr_samples.append({
                "timestamp": curr["timestamp_iso"],
                "distance_km": distance_km,
                "elapsed_min": elapsed_min,
                "hr": float(curr["hr"]),
                "effort_index": elapsed_min,
                "dt_s": dt_s,
            })
        if len(hr_samples) >= 3:
            mode = "hr_drift"
            samples = hr_samples
        else:
            return empty_result

    if mode == "hr_drift":
        # Compare HR against the initial-third session median to capture progressive cardiovascular strain / spikes
        baseline_count = max(1, len(samples) // 3)
        baseline_hrs = sorted(s["hr"] for s in samples[:baseline_count])
        baseline_hr = baseline_hrs[len(baseline_hrs) // 2]
        for idx, sample in enumerate(samples):
            expected_hr = baseline_hr
            residual = sample["hr"] - expected_hr
            sample["expected_hr"] = expected_hr
            sample["residual_raw"] = residual
        for idx, sample in enumerate(samples):
            start = max(0, idx - 2)
            end = min(len(samples), idx + 3)
            sample["residual_bpm"] = sum(samples[j]["residual_raw"] for j in range(start, end)) / (end - start)
    else:
        mean_effort = sum(s["effort_index"] for s in samples) / len(samples)
        mean_hr = sum(s["hr"] for s in samples) / len(samples)
        var_effort = sum((s["effort_index"] - mean_effort) ** 2 for s in samples)
        cov = sum((s["effort_index"] - mean_effort) * (s["hr"] - mean_hr) for s in samples)

        slope = (cov / var_effort) if var_effort > 1e-6 else 0.0
        intercept = mean_hr - slope * mean_effort

        for sample in samples:
            expected_hr = intercept + slope * sample["effort_index"]
            sample["expected_hr"] = expected_hr
            sample["residual_raw"] = sample["hr"] - expected_hr
        for idx, sample in enumerate(samples):
            start = max(0, idx - 2)
            end = min(len(samples), idx + 3)
            sample["residual_bpm"] = sum(samples[j]["residual_raw"] for j in range(start, end)) / (end - start)

    elevated_secs = 0.0
    max_residual = max(sample["residual_bpm"] for sample in samples)
    episode_start = None
    episodes: list[dict] = []

    for sample in samples:
        elevated = sample["residual_bpm"] >= 8.0
        sample["flag_elevated"] = elevated
        if elevated:
            elevated_secs += sample["dt_s"]
            if episode_start is None:
                episode_start = sample
        elif episode_start is not None:
            episodes.append({"start": episode_start["timestamp"], "end": sample["timestamp"]})
            episode_start = None

    if episode_start is not None:
        episodes.append({"start": episode_start["timestamp"], "end": samples[-1]["timestamp"]})

    total_secs = sum(s["dt_s"] for s in samples)
    elevated_pct = (elevated_secs / total_secs) * 100.0 if total_secs > 0 else 0.0
    elevated_minutes = elevated_secs / 60.0

    score = min(100.0, max(0.0, elevated_pct * 1.2 + max(max_residual - 6.0, 0.0) * 4.0))
    if score < 20.0:
        band = "Low"
    elif score < 45.0:
        band = "Moderate"
    elif score < 70.0:
        band = "High"
    else:
        band = "Very High"

    return {
        "mode": mode,
        "series": [
            {
                "timestamp": s["timestamp"],
                "distance_km": s["distance_km"],
                "elapsed_min": s["elapsed_min"],
                "hr": s["hr"],
                "expected_hr": s["expected_hr"],
                "residual_raw": s["residual_raw"],
                "residual_bpm": s["residual_bpm"],
                "flag_elevated": s["flag_elevated"],
            }
            for s in samples
        ],
        "episodes": episodes,
        "summary": {
            "score": score,
            "band": band,
            "elevated_minutes": elevated_minutes,
            "elevated_pct": elevated_pct,
            "max_residual_bpm": max_residual,
        },
        "defaults": {"smoothing_points": 5, "threshold_bpm": 8.0},
    }


def _insulin_stress_effect_analytics(
    activity_points: list[dict],
    bolus_events_all: list[dict],
    weather_points: list[dict],
    hr_basis: dict | None = None,
    modality: str = "aerobic",
) -> dict:
    """Heuristic proxy for exercise-related insulin potentiation during active bolus windows.

    Supports both outdoor GPS workouts and indoor non-GPS workouts (time-indexed %HRR effort).
    Scaled by directional modality potentiation weights grounded in T1DEXI (Riddell et al., 2023).
    Non-diagnostic and intended for retrospective trend tracking only.
    """
    basis = hr_basis or resolve_hr_basis()
    mod_key = (modality or "aerobic").strip().lower()
    modality_factor = MODALITY_POTENTIATION_FACTORS.get(mod_key, 0.85)
    defaults_block = {
        "iob_window_minutes": 240,
        "max_hr_reference": basis["hr_max"],
        "hr_rest_reference": basis["hr_rest"],
        "modality": mod_key,
        "modality_factor": modality_factor,
    }

    if len(activity_points) < 2:
        return {
            "series": [],
            "summary": {
                "stress_multiplier": None,
                "band": None,
                "overlap_minutes": None,
                "weighted_overlap_minutes": None,
                "peak_iob_units_proxy": None,
                "peak_stress_index": None,
            },
            "defaults": defaults_block,
        }

    activity_start_ts = float(activity_points[0]["timestamp"])
    weather_pairs: list[tuple[float, dict]] = []
    for row in weather_points:
        try:
            ts = datetime.fromisoformat(row["timestamp"]).timestamp()
        except (KeyError, ValueError):
            continue
        weather_pairs.append((ts, row))
    weather_pairs.sort(key=lambda x: x[0])

    bolus_rows: list[tuple[float, float]] = []
    for row in bolus_events_all:
        try:
            ts = datetime.fromisoformat(row["timestamp"]).timestamp()
            units = float(row["units"])
        except (KeyError, TypeError, ValueError):
            continue
        if units > 0:
            bolus_rows.append((ts, units))
    bolus_rows.sort(key=lambda x: x[0])

    if not bolus_rows:
        return {
            "series": [],
            "summary": {
                "stress_multiplier": None,
                "band": None,
                "overlap_minutes": 0.0,
                "weighted_overlap_minutes": 0.0,
                "peak_iob_units_proxy": 0.0,
                "peak_stress_index": None,
            },
            "defaults": defaults_block,
        }

    iob_window_s = 4.0 * 3600.0
    series: list[dict] = []
    weighted_overlap_minutes = 0.0
    overlap_minutes = 0.0

    peak_iob_units_proxy = 0.0
    peak_stress_index = 0.0
    weighted_stress_sum = 0.0
    weighted_base_sum = 0.0

    for i in range(1, len(activity_points)):
        prev = activity_points[i - 1]
        curr = activity_points[i]

        if prev.get("timestamp") is None or curr.get("timestamp") is None:
            continue
        if curr.get("hr") is None:
            continue

        dt_s = float(curr["timestamp"]) - float(prev["timestamp"])
        if dt_s <= 0 or dt_s > 180:
            continue
        dt_min = dt_s / 60.0

        dist_m = None
        if prev.get("distance_m") is not None and curr.get("distance_m") is not None:
            delta_m = float(curr["distance_m"]) - float(prev["distance_m"])
            if delta_m > 0:
                dist_m = delta_m
        if dist_m is None and prev.get("lat") is not None and prev.get("lon") is not None and curr.get("lat") is not None and curr.get("lon") is not None:
            dist_m = _haversine_km(float(prev["lat"]), float(prev["lon"]), float(curr["lat"]), float(curr["lon"])) * 1000.0

        grade_pct = 0.0
        if dist_m is not None and dist_m >= 20.0 and prev.get("altitude_m") is not None and curr.get("altitude_m") is not None:
            grade_pct = ((float(curr["altitude_m"]) - float(prev["altitude_m"])) / dist_m) * 100.0

        mid_ts = (float(prev["timestamp"]) + float(curr["timestamp"])) / 2.0
        # Use POSIX timestamp from timestamp_iso so bolus timestamps (UTC POSIX) match FIT epoch timestamps
        try:
            prev_unix = datetime.fromisoformat(prev["timestamp_iso"]).timestamp()
            curr_unix = datetime.fromisoformat(curr["timestamp_iso"]).timestamp()
            mid_unix = (prev_unix + curr_unix) / 2.0
        except (KeyError, ValueError):
            mid_unix = mid_ts

        iob_units_proxy = 0.0
        for bolus_ts, bolus_units in bolus_rows:
            elapsed = mid_unix - bolus_ts
            if elapsed < 0 or elapsed > iob_window_s:
                continue
            remaining = 1.0 - (elapsed / iob_window_s)
            iob_units_proxy += bolus_units * max(remaining, 0.0)

        if iob_units_proxy < 0.05:
            continue

        hr = float(curr["hr"])
        hrr_frac = _hrr_pct(hr, basis) / 100.0
        hr_load = max(min(hrr_frac, 1.4), 0.0)
        uphill_load = max(min(grade_pct / 8.0, 1.0), 0.0)

        wx = _weather_interp(mid_unix, weather_pairs) if weather_pairs else None
        apparent_c = float(wx["apparent_c"]) if wx and wx.get("apparent_c") is not None else None
        heat_load = max(min(((apparent_c or 18.0) - 18.0) / 10.0, 1.0), 0.0) if weather_pairs else 0.0

        exertion_delta = ((0.45 * hr_load) + (0.20 * uphill_load) + (0.10 * heat_load)) * modality_factor
        stress_index = max(0.8, min(1.9, 1.0 + exertion_delta))

        iob_weight = min(iob_units_proxy / 3.0, 1.0)
        overlap_minutes += dt_min
        weighted_overlap_minutes += dt_min * iob_weight
        weighted_stress_sum += dt_min * iob_weight * stress_index
        weighted_base_sum += dt_min * iob_weight

        peak_iob_units_proxy = max(peak_iob_units_proxy, iob_units_proxy)
        peak_stress_index = max(peak_stress_index, stress_index)

        elapsed_min = round((float(curr["timestamp"]) - activity_start_ts) / 60.0, 2)
        series.append({
            "timestamp": curr["timestamp_iso"],
            "distance_km": (float(curr["distance_m"]) / 1000.0) if curr.get("distance_m") is not None else None,
            "elapsed_min": elapsed_min,
            "iob_units_proxy": iob_units_proxy,
            "stress_index": stress_index,
            "insulin_effect_index": stress_index * iob_weight,
        })

    if weighted_base_sum <= 0:
        return {
            "series": series,
            "summary": {
                "stress_multiplier": None,
                "band": None,
                "overlap_minutes": overlap_minutes,
                "weighted_overlap_minutes": weighted_overlap_minutes,
                "peak_iob_units_proxy": peak_iob_units_proxy,
                "peak_stress_index": peak_stress_index if peak_stress_index > 0 else None,
            },
            "defaults": defaults_block,
        }

    multiplier = weighted_stress_sum / weighted_base_sum
    if multiplier < 1.10:
        band = "Low"
    elif multiplier < 1.25:
        band = "Moderate"
    elif multiplier < 1.40:
        band = "High"
    else:
        band = "Very High"

    return {
        "series": series,
        "summary": {
            "stress_multiplier": multiplier,
            "band": band,
            "overlap_minutes": overlap_minutes,
            "weighted_overlap_minutes": weighted_overlap_minutes,
            "peak_iob_units_proxy": peak_iob_units_proxy,
            "peak_stress_index": peak_stress_index,
        },
        "defaults": defaults_block,
    }


def _sensor_gap_detection(activity_points: list[dict], bg_points_all: list[dict]) -> list[dict]:
    """Detect CGM sensor gaps > 15 min during the activity window."""
    if not activity_points or len(bg_points_all) < 2:
        return []

    walk_start = datetime.fromisoformat(activity_points[0]["timestamp_iso"])
    walk_end = datetime.fromisoformat(activity_points[-1]["timestamp_iso"])

    walk_bg_times: list[datetime] = []
    for p in bg_points_all:
        try:
            ts = datetime.fromisoformat(p["timestamp"])
        except (KeyError, ValueError):
            continue
        if walk_start <= ts <= walk_end:
            walk_bg_times.append(ts)
    walk_bg_times.sort()

    gap_threshold = timedelta(minutes=15)
    gaps: list[dict] = []
    for i in range(1, len(walk_bg_times)):
        gap = walk_bg_times[i] - walk_bg_times[i - 1]
        if gap > gap_threshold:
            gaps.append({
                "start": walk_bg_times[i - 1].isoformat(),
                "end": walk_bg_times[i].isoformat(),
                "duration_min": round(gap.total_seconds() / 60.0, 1),
            })
    return gaps


def _extended_recovery_phases(activity_points: list[dict], bg_points_all: list[dict]) -> list[dict]:
    """BG in 0-2 h, 2-6 h, 6-12 h post-activity for delayed-hypo detection (Scott et al. 2021)."""
    if not activity_points:
        return []

    walk_end = datetime.fromisoformat(activity_points[-1]["timestamp_iso"])
    phase_defs = [
        ("post_0_2h", "0–2 h post", walk_end, walk_end + timedelta(hours=2)),
        ("post_2_6h", "2–6 h post", walk_end + timedelta(hours=2), walk_end + timedelta(hours=6)),
        ("post_6_12h", "6–12 h post", walk_end + timedelta(hours=6), walk_end + timedelta(hours=12)),
    ]

    all_bg: list[tuple[datetime, float]] = []
    for p in bg_points_all:
        try:
            all_bg.append((datetime.fromisoformat(p["timestamp"]), float(p["bg"])))
        except (KeyError, ValueError, TypeError):
            continue

    phases: list[dict] = []
    for key, label, start_dt, end_dt in phase_defs:
        phase_bg = [(ts, bg) for ts, bg in all_bg if start_dt <= ts < end_dt]
        if not phase_bg:
            phases.append({
                "key": key, "label": label, "count": 0,
                "min_bg": None, "mean_bg": None, "hypos": 0, "slope_per_hour": None,
            })
            continue
        values = [bg for _, bg in phase_bg]
        phases.append({
            "key": key,
            "label": label,
            "count": len(phase_bg),
            "min_bg": round(min(values), 2),
            "mean_bg": round(sum(values) / len(values), 2),
            "hypos": sum(1 for v in values if v <= 3.9),
            "slope_per_hour": _bg_slope_per_hour(phase_bg),
        })
    return phases


def _detect_ihe_bursts(activity_points: list[dict], max_hr_reference: float = 175.0) -> int:
    """Count intermittent high-intensity HR excursions (IHE, >=85% HRmax for >=10s; Parent et al. 2024)."""
    threshold = 0.85 * float(max_hr_reference)
    pts = sorted(activity_points, key=lambda p: p["timestamp"])
    burst_count = 0
    in_burst = False
    burst_start_ts: float | None = None
    for p in pts:
        hr = p.get("hr")
        if hr is None:
            if in_burst:
                in_burst = False
            continue
        ts = float(p["timestamp"])
        if hr >= threshold:
            if not in_burst:
                in_burst = True
                burst_start_ts = ts
        else:
            if in_burst and burst_start_ts is not None:
                if ts - burst_start_ts >= 10.0:
                    burst_count += 1
            in_burst = False
            burst_start_ts = None
    if in_burst and burst_start_ts is not None and pts:
        last_ts = float(pts[-1]["timestamp"])
        if last_ts - burst_start_ts >= 10.0:
            burst_count += 1
    return burst_count


def detect_paired_sessions(
    day_activities: list[dict],
    max_gap_minutes: int = 60,
    focus_activity_id: str | None = None,
) -> list[dict]:
    """Detect back-to-back exercise sessions separated by <= max_gap_minutes on the same day.

    Grounded in Yardley et al. (2012, doi:10.2337/dc11-1844): performing resistance exercise
    before aerobic exercise attenuates acute glycemic drop and stabilizes post-exercise glucose.
    """
    parsed: list[tuple[datetime, datetime, dict]] = []
    for act in day_activities or []:
        start_raw = act.get("start_time")
        if not start_raw:
            continue
        try:
            st = datetime.fromisoformat(str(start_raw).replace("Z", "+00:00"))
            if st.tzinfo is None:
                st = st.replace(tzinfo=timezone.utc)
        except ValueError:
            continue

        et = None
        end_raw = act.get("end_time")
        if end_raw:
            try:
                et = datetime.fromisoformat(str(end_raw).replace("Z", "+00:00"))
                if et.tzinfo is None:
                    et = et.replace(tzinfo=timezone.utc)
            except ValueError:
                et = None
        if et is None:
            dur_h = act.get("duration_h")
            dur_s = float(dur_h) * 3600.0 if dur_h and float(dur_h) > 0 else 1800.0
            et = st + timedelta(seconds=dur_s)

        parsed.append((st, et, act))

    if len(parsed) < 2:
        return []

    parsed.sort(key=lambda item: (item[0], str(item[2].get("id") or "")))
    pairs: list[dict] = []

    for i in range(len(parsed) - 1):
        st1, et1, a1 = parsed[i]
        st2, _et2, a2 = parsed[i + 1]
        if a1.get("id") and a1.get("id") == a2.get("id"):
            continue
        gap_mins = round((st2 - et1).total_seconds() / 60.0, 1)
        if not (-5.0 <= gap_mins <= float(max_gap_minutes)):
            continue

        m1 = (a1.get("modality") or "aerobic").strip().lower()
        m2 = (a2.get("modality") or "aerobic").strip().lower()
        if m1 == "resistance" and m2 == "aerobic":
            order_pattern = "resistance_before_aerobic"
            clinical_note = (
                f"Resistance preceded aerobic exercise by {max(0.0, gap_mins):.0f} min. "
                "Clinical trial evidence (Yardley et al., 2012) shows resistance-first ordering can attenuate "
                "acute glucose drops during subsequent aerobic work, though delayed 6–12 h sensitivity still warrants monitoring."
            )
        elif m1 == "aerobic" and m2 == "resistance":
            order_pattern = "aerobic_before_resistance"
            clinical_note = (
                f"Aerobic preceded resistance exercise by {max(0.0, gap_mins):.0f} min. "
                "Starting with continuous aerobic work carries higher acute drop exposure before resistance begins "
                "(Yardley et al., 2012); watch for cumulative post-session hypoglycemia."
            )
        elif m1 == "resistance" and m2 == "interval":
            order_pattern = "resistance_before_interval"
            clinical_note = (
                f"Resistance preceded interval/HIIT work by {max(0.0, gap_mins):.0f} min; "
                "combined anaerobic/intermittent load often moderates acute drops but increases delayed insulin sensitivity."
            )
        elif m1 == "interval" and m2 == "aerobic":
            order_pattern = "interval_before_aerobic"
            clinical_note = (
                f"Interval/HIIT preceded aerobic exercise by {max(0.0, gap_mins):.0f} min; "
                "prior high-intensity bursts may briefly buffer early aerobic decline while extending recovery demand."
            )
        elif m1 == m2:
            order_pattern = "same_modality"
            clinical_note = (
                f"Back-to-back {m1} sessions separated by {max(0.0, gap_mins):.0f} min; "
                "evaluate total cumulative duration and glycogen depletion across the combined window."
            )
        else:
            order_pattern = "other_sequence"
            clinical_note = (
                f"Back-to-back sessions ({m1} → {m2}) separated by {max(0.0, gap_mins):.0f} min; "
                "monitor cumulative glycemic trajectory across both bouts."
            )

        bg_d1 = a1.get("bg_delta")
        bg_d2 = a2.get("bg_delta")
        combined_delta = None
        if bg_d1 is not None and bg_d2 is not None:
            combined_delta = round(float(bg_d1) + float(bg_d2), 2)
        elif bg_d1 is not None:
            combined_delta = round(float(bg_d1), 2)
        elif bg_d2 is not None:
            combined_delta = round(float(bg_d2), 2)

        pair_obj = {
            "first_activity_id": a1.get("id"),
            "second_activity_id": a2.get("id"),
            "first_name": a1.get("name") or (a1.get("sport_type") or "Activity").replace("_", " ").title(),
            "second_name": a2.get("name") or (a2.get("sport_type") or "Activity").replace("_", " ").title(),
            "first_sport_type": a1.get("sport_type") or "walking",
            "second_sport_type": a2.get("sport_type") or "walking",
            "first_modality": m1,
            "second_modality": m2,
            "gap_minutes": max(0.0, gap_mins),
            "order_pattern": order_pattern,
            "clinical_note": clinical_note,
            "combined_bg_delta_mmol": combined_delta,
        }
        if focus_activity_id is None or focus_activity_id in (a1.get("id"), a2.get("id")):
            pairs.append(pair_obj)

    return pairs


def _exercise_risk_profile(
    activity_points: list[dict],
    bg_points_all: list[dict],
    metrics: dict,
    recovery_phases: list[dict],
    bolus_events_all: list[dict] | None = None,
    modality: str = "aerobic",
    hr_basis: dict | None = None,
    user_settings: dict | None = None,
) -> dict:
    """Evidence-based, modality-aware retrospective risk assessment and next-activity preparation guide.

    Clinical basis:
    - Riddell et al. 2017 (PMID 28126459) & 2023 T1DEXI (PMID 36795053): modality & intensity stratification
    - Scott et al. 2021 (PMID 33864810): post-exercise recovery protocol & 0.4 g/kg bedtime carbs
    - Zaharieva et al. 2020 (PMID 33011134): closed-loop exercise strategies
    - van den Boom et al. 2021 (PMID 32652903): IOB at activity start
    - Parent et al. 2024 (PMID 38513989): IHE burst protection
    - Kanaley et al. 2022 (PMID 35029593) & Bowler et al. 2023 (PMID 36572039): T2D & non-diabetic CGM context
    """
    if not activity_points:
        return {}

    basis = hr_basis or resolve_hr_basis(user_settings)
    settings = user_settings or {}
    user_type = settings.get("user_type") or "diabetic_closed_loop"
    is_insulin_user = user_type in ("diabetic_closed_loop", "diabetic_pump", "diabetic_mdi")
    mod_key = (modality or "aerobic").strip().lower()
    if mod_key not in ("aerobic", "interval", "resistance", "mixed"):
        mod_key = "mixed"

    walk_start = datetime.fromisoformat(activity_points[0]["timestamp_iso"])
    walk_end = datetime.fromisoformat(activity_points[-1]["timestamp_iso"])

    all_bg: list[tuple[datetime, float]] = []
    for p in bg_points_all:
        try:
            all_bg.append((datetime.fromisoformat(p["timestamp"]), float(p["bg"])))
        except (KeyError, ValueError, TypeError):
            continue
    all_bg.sort(key=lambda x: x[0])

    def _nearest_bg(target: datetime, window_min: float = 20.0) -> float | None:
        w = timedelta(minutes=window_min)
        candidates = [(ts, bg) for ts, bg in all_bg if abs(ts - target) <= w]
        return min(candidates, key=lambda x: abs(x[0] - target))[1] if candidates else None

    bg_at_start = _nearest_bg(walk_start)
    bg_at_end = _nearest_bg(walk_end)

    bg_at_30min = _nearest_bg(walk_start + timedelta(minutes=30), window_min=10.0)
    first_30_drop_rate: float | None = None
    rest_drop_rate: float | None = None
    first_30_flag: str | None = None
    if bg_at_start is not None and bg_at_30min is not None:
        first_30_drop_rate = round((bg_at_30min - bg_at_start) / 0.5, 2)
        first_30_flag = "rapid" if first_30_drop_rate < -2.0 else ("elevated" if first_30_drop_rate < -0.5 else "normal")
    walk_duration_h = (walk_end - walk_start).total_seconds() / 3600.0
    if bg_at_30min is not None and bg_at_end is not None and walk_duration_h > 0.5:
        rest_h = walk_duration_h - 0.5
        if rest_h > 0.1:
            rest_drop_rate = round((bg_at_end - bg_at_30min) / rest_h, 2)

    ihe_burst_count = _detect_ihe_bursts(activity_points, max_hr_reference=basis["hr_max"])
    post_exercise_hyper = bg_at_end is not None and 8.0 < bg_at_end <= 12.0
    risk_window_end_iso = (walk_end + timedelta(hours=12)).isoformat()

    iob_window_s = 4.0 * 3600.0
    iob_at_start: float | None = None
    iob_flag: str | None = None
    if bolus_events_all:
        ws_ts = walk_start.timestamp()
        iob_sum = 0.0
        for row in bolus_events_all:
            try:
                bolus_ts = datetime.fromisoformat(row["timestamp"]).timestamp()
                units = float(row["units"])
            except (KeyError, ValueError, TypeError):
                continue
            elapsed = ws_ts - bolus_ts
            if elapsed < 0 or elapsed > iob_window_s:
                continue
            iob_sum += units * max(1.0 - (elapsed / iob_window_s), 0.0)
        iob_at_start = round(iob_sum, 2)
        if iob_at_start >= 2.0:
            iob_flag = "high"
        elif iob_at_start >= 1.0:
            iob_flag = "moderate"
        else:
            iob_flag = "low"

    # Intensity by personalized %HRR (ACSM Karvonen)
    avg_hr = metrics.get("avg_hr")
    if avg_hr is not None:
        avg_hrr = _hrr_pct(float(avg_hr), basis)
        if avg_hrr >= 60.0:
            intensity = "vigorous"
        elif avg_hrr >= 40.0:
            intensity = "moderate"
        else:
            intensity = "light"
    else:
        intensity = "unknown"

    # Modality x intensity lookup (bolus_reduction_pct, basal_reduction_pct, carbs_per_hour_g)
    modality_tables = {
        "aerobic": {
            "light": (25, 50, 15),
            "moderate": (50, 65, 25),
            "vigorous": (75, 80, 30),
            "unknown": (50, 65, 20),
        },
        "interval": {
            "light": (25, 25, 10),
            "moderate": (25, 50, 15),
            "vigorous": (50, 60, 20),
            "unknown": (25, 50, 15),
        },
        "resistance": {
            "light": (0, 0, 0),
            "moderate": (0, 20, 0),
            "vigorous": (25, 30, 10),
            "unknown": (0, 20, 0),
        },
        "mixed": {
            "light": (25, 30, 10),
            "moderate": (35, 50, 15),
            "vigorous": (50, 60, 20),
            "unknown": (35, 50, 15),
        },
    }
    bolus_reduction_pct, basal_reduction_pct, carbs_per_hour_g = modality_tables[mod_key][intensity]

    modality_summaries = {
        "aerobic": (
            "Continuous aerobic exercise typically produces the largest acute blood glucose decline "
            "(~1.0–1.2 mmol/L per 30 min in T1DEXI; Riddell et al., 2023) along with sustained post-exercise insulin sensitivity."
        ),
        "interval": (
            "Interval/HIIT exercise typically causes an intermediate acute glucose drop (~0.8 mmol/L in T1DEXI; "
            "Riddell et al., 2023) and brief catecholamine-driven stability or rises during high-intensity bursts (Parent et al., 2024), "
            "followed by delayed post-exercise hypoglycemia risk."
        ),
        "resistance": (
            "Resistance/strength training typically drives the smallest acute glucose drop (~0.5 mmol/L in T1DEXI; "
            "Riddell et al., 2023) and may produce flat or mildly rising glucose during the session due to counter-regulatory hormones, "
            "while still increasing delayed 6–12 h insulin sensitivity."
        ),
        "mixed": (
            "Mixed or variable-intensity activity produces blended aerobic/anaerobic glycemic responses depending on active IOB "
            "and sustained heart-rate load (Colberg et al., 2016); review observed trajectory and delayed recovery windows."
        ),
    }

    target_ranges = {
        "aerobic": (7.0, 10.0),
        "interval": (7.0, 10.0),
        "resistance": (5.0, 10.0),
        "mixed": (6.5, 10.0),
    }
    prewalk_target_min, prewalk_target_max = target_ranges[mod_key]
    if bg_at_start is None:
        prewalk_assessment = None
    elif bg_at_start > 15.0:
        prewalk_assessment = "contraindicated_cl"
    elif bg_at_start < prewalk_target_min:
        prewalk_assessment = "low"
    elif bg_at_start <= prewalk_target_max:
        prewalk_assessment = "optimal"
    else:
        prewalk_assessment = "high"

    slope = metrics.get("bg_slope_during_h")
    drop_flag = None
    projected_hypo_min = None
    if slope is not None:
        if slope < -2.0:
            drop_flag = "rapid"
        elif slope < -0.5:
            drop_flag = "elevated"
        else:
            drop_flag = "normal"
        if slope < 0 and bg_at_end is not None and bg_at_end > 3.9:
            projected_hypo_min = round(((bg_at_end - 3.9) / abs(slope)) * 60.0)

    overnight_risk = "low"
    for phase in recovery_phases:
        if phase["key"] in ("post_2_6h", "post_6_12h"):
            if phase.get("hypos", 0) > 0:
                overnight_risk = "confirmed"
                break
            s, m = phase.get("slope_per_hour"), phase.get("min_bg")
            if (s is not None and s < -1.5) or (m is not None and m < 4.5):
                overnight_risk = "elevated"

    early = next((p for p in recovery_phases if p["key"] == "post_0_2h"), {})
    early_carb_trigger = (
        early.get("min_bg") is not None
        and early["min_bg"] < 8.0
        and early.get("count", 0) > 0
    )

    duration_h = metrics.get("duration_h") or 0.0
    total_carbs_g = round(duration_h * carbs_per_hour_g)

    # Scott et al. 2021 weight-based recovery guidance
    raw_weight = settings.get("weight_kg")
    weight_kg = float(raw_weight) if raw_weight is not None else None
    bedtime_recovery_carbs_g = int(round(0.4 * weight_kg)) if weight_kg is not None else None
    bedtime_recovery_formula = "0.4 g/kg (Scott et al., 2021)"
    endurance_refuel_g_per_h = None
    if weight_kg is not None and duration_h >= 1.5 and mod_key in ("aerobic", "interval"):
        endurance_refuel_g_per_h = f"{int(round(1.0 * weight_kg))}–{int(round(1.2 * weight_kg))} g/h (1.0–1.2 g/kg/h)"

    # Regimen-specific adaptation (suppress insulin prescriptions for non-insulin regimens)
    if user_type == "diabetic_lifestyle":
        regimen_guidance = (
            "Non-insulin / lifestyle regimen (Kanaley et al., 2022): focus on postprandial glucose attenuation, "
            "combining aerobic and resistance training weekly, and avoiding >2 consecutive sedentary days to preserve 24–72 h insulin sensitivity."
        )
        bolus_reduction_pct = None
        basal_reduction_pct = None
    elif user_type in ("non_diabetic_cgm", "non_diabetic"):
        regimen_guidance = (
            "Non-diabetic CGM context (Bowler et al., 2023): interpret glucose trends around carbohydrate availability, "
            "fuelling adequacy for prolonged sessions, and recovery stability rather than clinical insulin alarms."
        )
        bolus_reduction_pct = None
        basal_reduction_pct = None
    else:
        regimen_guidance = (
            "Insulin therapy context (Riddell et al., 2017/2023; Scott et al., 2021): "
            f"tailored for {mod_key} ({intensity}) activity; review active IOB, pre-activity trend, and delayed 6–12 h recovery."
        )

    next_activity_guide = {
        "modality": mod_key,
        "target_bg_range": [prewalk_target_min, prewalk_target_max],
        "intensity": intensity,
        "basal_reduction_pct": basal_reduction_pct,
        "basal_timing_min": 90 if is_insulin_user else None,
        "bolus_reduction_pct": bolus_reduction_pct,
        "carbs_per_hour_g": carbs_per_hour_g,
        "total_carbs_g": total_carbs_g,
        "recovery_bolus_reduction_pct": (25 if mod_key == "resistance" else 35) if is_insulin_user else None,
        "recovery_basal_reduction_h": 9 if is_insulin_user else None,
        "bedtime_recovery_carbs_g": bedtime_recovery_carbs_g,
        "bedtime_recovery_formula": bedtime_recovery_formula,
        "endurance_refuel_g_per_h": endurance_refuel_g_per_h,
        "weight_kg": weight_kg,
        "cl_temp_target_mmol": 8.3 if is_insulin_user else None,
        "cl_temp_target_mgdl": 150 if is_insulin_user else None,
        "cl_temp_start_min_before": 90 if is_insulin_user else None,
        "regimen_guidance": regimen_guidance,
    }

    return {
        "modality": mod_key,
        "modality_summary": modality_summaries[mod_key],
        "disclaimer": CLINICAL_DISCLAIMER,
        "prewalk": {
            "bg_at_start": bg_at_start,
            "target_range": [prewalk_target_min, prewalk_target_max],
            "assessment": prewalk_assessment,
            "iob_at_start": iob_at_start,
            "iob_flag": iob_flag,
        },
        "during": {
            "intensity": intensity,
            "bg_at_end": bg_at_end,
            "drop_rate_mmol_h": slope,
            "drop_flag": drop_flag,
            "projected_hypo_min": projected_hypo_min,
            "first_30_drop_rate": first_30_drop_rate,
            "first_30_flag": first_30_flag,
            "rest_drop_rate": rest_drop_rate,
            "ihe_burst_count": ihe_burst_count,
            "post_exercise_hyper": post_exercise_hyper,
        },
        "recovery": {
            "early_carb_trigger_met": early_carb_trigger,
            "overnight_risk": overnight_risk,
            "risk_window_end_iso": risk_window_end_iso,
        },
        "nextActivity": next_activity_guide,
        "nextWalk": dict(next_activity_guide),
    }


def compute_stress_summary_for_walk_dir(
    walk_dir: Path,
    load_walk_meta_fn: Callable[[Path], dict],
    hr_basis: dict | None = None,
) -> dict | None:
    fit_files = sorted(walk_dir.glob("*.fit"))
    if not fit_files:
        return None

    activity_points: list[dict] = []
    for fit_path in fit_files:
        parsed = _parse_fit_records(fit_path.read_bytes())
        activity_points.extend(parsed["points"])
    activity_points.sort(key=lambda p: p["timestamp"])
    if not activity_points:
        return None

    stress = _stress_decoupling_analytics(activity_points, [], hr_basis=hr_basis)
    summary = stress.get("summary") or {}
    if summary.get("score") is None:
        return None

    meta = load_walk_meta_fn(walk_dir)
    metrics = _summary_metrics(activity_points, [], [])
    return {
        "walk_id": meta.get("id"),
        "date": meta.get("date"),
        "name": meta.get("name") or meta.get("date") or meta.get("id"),
        "start_time": meta.get("start_time") or activity_points[0].get("timestamp_iso"),
        "sport_type": meta.get("sport_type") or "walking",
        "modality": meta.get("modality") or "aerobic",
        "score": summary.get("score"),
        "band": summary.get("band"),
        "elevated_minutes": summary.get("elevated_minutes"),
        "distance_km": metrics.get("distance_km"),
    }


def build_walk_analysis_payload(
    walk_dir: Path,
    walk_meta: dict,
    other_walk_dirs: list[Path],
    load_walk_meta_fn: Callable[[Path], dict],
    user_settings: dict | None = None,
    wellness_resting_hr: float | None = None,
    same_day_activities: list[dict] | None = None,
) -> tuple[str, str | None, dict, dict, dict | None, dict | None]:
    date = walk_meta["date"]
    walk_name = walk_meta["name"]
    hr_basis = resolve_hr_basis(user_settings=user_settings, wellness_resting_hr=wellness_resting_hr)

    fit_files = sorted(walk_dir.glob("*.fit"))
    csv_files = sorted(walk_dir.glob("*.csv"))
    gpx_files = sorted(walk_dir.glob("*.gpx"))

    activity_points: list[dict] = []
    fit_track: list[list[float]] = []
    session_meta: dict = {}
    laps: list[dict] = []
    for fit_path in fit_files:
        parsed = _parse_fit_records(fit_path.read_bytes())
        activity_points.extend(parsed["points"])
        fit_track.extend(parsed["track"])
        if parsed.get("session") and not session_meta:
            session_meta = parsed["session"]
        if parsed.get("laps"):
            laps.extend(parsed["laps"])

    activity_points.sort(key=lambda p: p["timestamp"])

    # Resolve sport, sub_sport, indoor flag, and modality (respecting user override)
    sport_type = walk_meta.get("sport_type") or "walking"
    sub_sport = walk_meta.get("sub_sport")
    if (walk_meta.get("modality_source") == "default" or not walk_meta.get("sport_type")) and (
        session_meta.get("sport_id") is not None or session_meta.get("sub_sport_id") is not None
    ):
        sport_type, sub_sport = normalize_fit_sport(session_meta.get("sport_id"), session_meta.get("sub_sport_id"))

    hr_available = any(p.get("hr") is not None for p in activity_points)
    modality_auto = classify_modality(
        sport_type,
        sub_sport,
        activity_points=activity_points,
        laps=laps,
        max_hr_ref=hr_basis["hr_max"],
    )
    modality_override = walk_meta.get("modality_override")
    if modality_override:
        modality = modality_override
        modality_source = "override"
    else:
        modality = modality_auto
        modality_source = "auto"

    if activity_points:
        start_dt = datetime.fromisoformat(activity_points[0]["timestamp_iso"]) - BG_CONTEXT_WINDOW
        end_dt = datetime.fromisoformat(activity_points[-1]["timestamp_iso"]) + BG_CONTEXT_WINDOW
        walk_start_ts = activity_points[0]["timestamp"]
        walk_end_ts = activity_points[-1]["timestamp"]
        walk_start_unix = datetime.fromisoformat(activity_points[0]["timestamp_iso"]).timestamp()
        walk_end_unix = datetime.fromisoformat(activity_points[-1]["timestamp_iso"]).timestamp()
        activity_duration_min = round(max(0.0, (walk_end_unix - walk_start_unix) / 60.0), 2)
    else:
        start_dt = None
        end_dt = None
        walk_start_ts = None
        walk_end_ts = None
        walk_start_unix = None
        walk_end_unix = None
        activity_duration_min = 0.0

    activity_series = []
    for p in activity_points:
        elapsed_min = (
            round((datetime.fromisoformat(p["timestamp_iso"]).timestamp() - walk_start_unix) / 60.0, 2)
            if walk_start_unix is not None
            else 0.0
        )
        activity_series.append({
            "timestamp_iso": p["timestamp_iso"],
            "distance_km": p["distance_m"] / 1000.0 if p.get("distance_m") is not None else None,
            "elapsed_min": elapsed_min,
            "hr": p.get("hr"),
            "altitude_m": p.get("altitude_m"),
            "cadence": p.get("cadence"),
            "power_w": p.get("power_w"),
            "speed_mps": p.get("speed_mps"),
        })

    chart_distance_values = [
        p["distance_m"] / 1000.0 for p in activity_points if p.get("distance_m") is not None
    ]
    walk_distance_end = max(chart_distance_values) if chart_distance_values else None
    walk_duration_secs = (walk_end_ts - walk_start_ts) if walk_start_ts is not None and walk_end_ts is not None else None
    has_positive_distance = walk_distance_end is not None and walk_distance_end > 0.05
    x_axis_mode = "distance" if has_positive_distance else "time"

    bg_buffer_secs = int(BG_CONTEXT_WINDOW.total_seconds())
    bg_buffer_km = (
        walk_distance_end * (bg_buffer_secs / walk_duration_secs)
        if has_positive_distance and walk_duration_secs and walk_duration_secs > 0
        else 0.0
    )
    chart_distance_start = -bg_buffer_km if has_positive_distance else None
    chart_distance_end = (walk_distance_end + bg_buffer_km) if has_positive_distance else None

    chart_time_start = -30.0 if activity_points else None
    chart_time_end = round(activity_duration_min + 30.0, 2) if activity_points else None

    bg_points: list[dict] = []
    basal_points: list[dict] = []
    bolus_events: list[dict] = []
    smartguard_events: list[dict] = []
    for csv_path in csv_files:
        parsed = _parse_carelink_csv(csv_path)
        bg_points.extend(parsed["bg"])
        basal_points.extend(parsed["basal"])
        bolus_events.extend(parsed["bolus"])
        smartguard_events.extend(parsed.get("smartguard", []))

    bg_points.sort(key=lambda x: x["timestamp"])
    basal_points.sort(key=lambda x: x["timestamp"])
    bolus_events.sort(key=lambda x: x["timestamp"])
    smartguard_events.sort(key=lambda x: x["timestamp"])
    bolus_events_all = list(bolus_events)
    basal_points_all = list(basal_points)
    bg_points_all = list(bg_points)

    bg_points = _window_filter(bg_points, start_dt, end_dt, "timestamp")
    basal_points = _window_filter(basal_points, start_dt, end_dt, "timestamp")
    bolus_events = _window_filter(bolus_events, start_dt, end_dt, "timestamp")
    smartguard_events = _window_filter(smartguard_events, start_dt, end_dt, "timestamp")

    dist_pairs: list[tuple[float, float]] = [
        (datetime.fromisoformat(p["timestamp_iso"]).timestamp(), p["distance_m"] / 1000.0)
        for p in activity_points if p.get("distance_m") is not None
    ] if has_positive_distance else []

    def _ts_to_elapsed_min(ts_secs: float) -> float | None:
        if walk_start_unix is None:
            return None
        return round((ts_secs - walk_start_unix) / 60.0, 2)

    def _ts_to_chart_dist(ts_secs: float) -> float | None:
        if not has_positive_distance:
            return None
        if walk_start_unix is not None and ts_secs < walk_start_unix:
            return max(
                -bg_buffer_km,
                ((ts_secs - walk_start_unix) / bg_buffer_secs) * bg_buffer_km,
            )
        if walk_end_unix is not None and walk_distance_end is not None and ts_secs > walk_end_unix:
            return min(
                walk_distance_end + bg_buffer_km,
                walk_distance_end + ((ts_secs - walk_end_unix) / bg_buffer_secs) * bg_buffer_km,
            )
        return _ts_to_dist_km(ts_secs, dist_pairs)

    for pt in bg_points:
        point_ts = datetime.fromisoformat(pt["timestamp"]).timestamp()
        pt["elapsed_min"] = _ts_to_elapsed_min(point_ts)
        pt["distance_km"] = _ts_to_chart_dist(point_ts)

    if walk_start_unix is not None and walk_end_unix is not None and basal_points_all:
        chart_start_unix = walk_start_unix - bg_buffer_secs
        chart_end_unix = walk_end_unix + bg_buffer_secs

        basal_rows: list[tuple[float, float]] = []
        for point in basal_points_all:
            try:
                ts_secs = datetime.fromisoformat(point["timestamp"]).timestamp()
                rate = float(point["rate"])
            except (KeyError, TypeError, ValueError):
                continue
            basal_rows.append((ts_secs, rate))
        basal_rows.sort(key=lambda row: row[0])

        carry_rate = None
        for ts_secs, rate in basal_rows:
            if ts_secs <= chart_start_unix:
                carry_rate = rate
            else:
                break

        chart_basal: list[dict] = []
        if carry_rate is not None:
            chart_basal.append({
                "timestamp": datetime.fromtimestamp(chart_start_unix, tz=timezone.utc).isoformat(),
                "rate": carry_rate,
                "distance_km": chart_distance_start,
                "elapsed_min": _ts_to_elapsed_min(chart_start_unix),
            })

        for ts_secs, rate in basal_rows:
            if ts_secs < chart_start_unix or ts_secs > chart_end_unix:
                continue
            dist = _ts_to_chart_dist(ts_secs)
            if has_positive_distance and dist is None:
                continue
            chart_basal.append({
                "timestamp": datetime.fromtimestamp(ts_secs, tz=timezone.utc).isoformat(),
                "rate": rate,
                "distance_km": dist,
                "elapsed_min": _ts_to_elapsed_min(ts_secs),
            })

        if chart_basal:
            compressed: list[dict] = [chart_basal[0]]
            for point in chart_basal[1:]:
                prev = compressed[-1]
                if abs(float(point["rate"]) - float(prev["rate"])) > 1e-9:
                    compressed.append(point)
            last_rate = compressed[-1]["rate"]
            compressed.append({
                "timestamp": datetime.fromtimestamp(chart_end_unix, tz=timezone.utc).isoformat(),
                "rate": last_rate,
                "distance_km": chart_distance_end,
                "elapsed_min": _ts_to_elapsed_min(chart_end_unix),
            })
            basal_points = compressed
        else:
            basal_points = []
    else:
        for pt in basal_points:
            point_ts = datetime.fromisoformat(pt["timestamp"]).timestamp()
            pt["elapsed_min"] = _ts_to_elapsed_min(point_ts)
            pt["distance_km"] = _ts_to_chart_dist(point_ts)

    for pt in bolus_events:
        point_ts = datetime.fromisoformat(pt["timestamp"]).timestamp()
        pt["elapsed_min"] = _ts_to_elapsed_min(point_ts)
        pt["distance_km"] = _ts_to_chart_dist(point_ts)

    for pt in smartguard_events:
        point_ts = datetime.fromisoformat(pt["timestamp"]).timestamp()
        pt["elapsed_min"] = _ts_to_elapsed_min(point_ts)
        pt["distance_km"] = _ts_to_chart_dist(point_ts)

    time_markers: list[dict] = []
    map_hour_markers: list[dict] = []
    if activity_points and dist_pairs:
        start_ts = activity_points[0]["timestamp"]
        end_ts = activity_points[-1]["timestamp"]
        t = start_ts + 1800
        while t <= end_ts:
            elapsed_min = (t - start_ts) // 60
            dist = _ts_to_dist_km((FIT_EPOCH + timedelta(seconds=t)).timestamp(), dist_pairs)
            if dist is not None:
                h, m = divmod(int(elapsed_min), 60)
                label = f"{h}h{m:02d}" if h else f"{int(elapsed_min)}min"
                time_markers.append({"distance_km": dist, "elapsed_min": float(elapsed_min), "label": label})
            t += 1800

        activity_points_with_coords = [
            point for point in activity_points
            if point.get("lat") is not None and point.get("lon") is not None
        ]
        t = start_ts + 3600
        while t <= end_ts and activity_points_with_coords:
            nearest_point = min(
                activity_points_with_coords,
                key=lambda point: abs(point["timestamp"] - t),
            )
            elapsed_hours = int((t - start_ts) // 3600)
            map_hour_markers.append({
                "lat": nearest_point["lat"],
                "lon": nearest_point["lon"],
                "label": f"{elapsed_hours}h",
            })
            t += 3600

    bg_pairs_for_map: list[tuple[float, float]] = []
    for point in bg_points:
        try:
            ts_unix = datetime.fromisoformat(point["timestamp"]).timestamp()
            bg_val = float(point["bg"])
        except (KeyError, TypeError, ValueError):
            continue
        bg_pairs_for_map.append((ts_unix, bg_val))
    bg_pairs_for_map.sort(key=lambda x: x[0])

    map_track: list[list[float | None]] = []
    for point in activity_points:
        if point.get("lat") is None or point.get("lon") is None:
            continue
        if abs(float(point["lat"])) < 1.0 and abs(float(point["lon"])) < 1.0:
            continue
        try:
            point_ts = datetime.fromisoformat(point["timestamp_iso"]).timestamp()
        except (KeyError, ValueError):
            point_ts = None
        bg_val = _interp_bg(point_ts, bg_pairs_for_map) if point_ts is not None and bg_pairs_for_map else None
        map_track.append([
            point["lat"],
            point["lon"],
            point.get("hr"),
            bg_val,
        ])

    if not map_track:
        if fit_track:
            map_track = fit_track
        elif gpx_files:
            map_track = _parse_gpx_track(gpx_files[0])
        else:
            map_track = []

    is_indoor = bool(
        walk_meta.get("is_indoor")
        or detect_is_indoor(sport_type, sub_sport, track=map_track, distance_m=(walk_distance_end * 1000.0 if walk_distance_end is not None else 0.0))
    )

    # Skip Open-Meteo weather fetch cleanly on indoor / non-GPS sessions
    weather_points: list[dict] = []
    if not is_indoor and activity_points and dist_pairs and map_track:
        weather_lat = map_track[0][0]
        weather_lon = map_track[0][1]
        if weather_lat is not None and weather_lon is not None:
            activity_start_dt = datetime.fromisoformat(activity_points[0]["timestamp_iso"])
            activity_end_dt = datetime.fromisoformat(activity_points[-1]["timestamp_iso"])
            weather_rows = _fetch_open_meteo_weather(weather_lat, weather_lon, activity_start_dt, activity_end_dt)
            for row in weather_rows:
                try:
                    ts = datetime.fromisoformat(row["timestamp"])
                    if ts.tzinfo is None:
                        ts = ts.replace(tzinfo=timezone.utc)
                except (KeyError, ValueError):
                    continue
                distance_km = _ts_to_dist_km(ts.timestamp(), dist_pairs)
                if distance_km is None:
                    continue
                weather_points.append({
                    "timestamp": row["timestamp"],
                    "distance_km": distance_km,
                    "elapsed_min": _ts_to_elapsed_min(ts.timestamp()),
                    "temp_c": row.get("temp_c"),
                    "apparent_c": row.get("apparent_c"),
                    "wind_kph": row.get("wind_kph"),
                    "wind_dir_deg": row.get("wind_dir_deg"),
                })

    metrics = _summary_metrics(
        activity_points,
        bg_points,
        bolus_events,
        user_settings=user_settings,
        session_meta=session_meta,
    )
    telemetry_summary = _build_telemetry_summary(
        activity_points,
        metrics,
        sport_type=sport_type,
        session_meta=session_meta,
        laps=laps,
    )
    phase_analytics = _phase_glucose_analytics(activity_points, bg_points)
    metrics["bg_slope_during_h"] = phase_analytics.get("during_slope_per_hour")
    intensity_analytics = _intensity_glucose_analytics(activity_points, bg_points, hr_basis=hr_basis)
    sensor_gaps = _sensor_gap_detection(activity_points, bg_points_all)
    recovery_phases = _extended_recovery_phases(activity_points, bg_points_all)
    risk_profile = _exercise_risk_profile(
        activity_points,
        bg_points_all,
        metrics,
        recovery_phases,
        bolus_events_all=bolus_events_all,
        modality=modality,
        hr_basis=hr_basis,
        user_settings=user_settings,
    )
    smartguard_summary = _smartguard_summary(activity_points, smartguard_events)
    weather_effort = (
        _weather_effort_analytics(activity_points, weather_points, metrics.get("duration_h"))
        if (not is_indoor and weather_points)
        else {
            "wind_profile": [],
            "wind_rose": [],
            "headwind_exposure_pct": None,
            "headwind_avg_kph": None,
            "tailwind_avg_kph": None,
            "weather_stress_score": None,
            "weather_stress_band": None,
        }
    )
    stress_analytics = _stress_decoupling_analytics(activity_points, weather_points, hr_basis=hr_basis)
    insulin_stress_effect = _insulin_stress_effect_analytics(
        activity_points,
        bolus_events_all,
        weather_points,
        hr_basis=hr_basis,
        modality=modality,
    )

    # Paired back-to-back sessions on the same day (<=60 min)
    day_acts_for_pairing: list[dict] = list(same_day_activities or [])
    current_entry = {
        "id": walk_meta.get("id"),
        "name": walk_name,
        "start_time": activity_points[0]["timestamp_iso"] if activity_points else walk_meta.get("start_time"),
        "end_time": activity_points[-1]["timestamp_iso"] if activity_points else walk_meta.get("end_time"),
        "duration_h": metrics.get("duration_h"),
        "sport_type": sport_type,
        "modality": modality,
        "bg_delta": metrics.get("bg_delta"),
    }
    if not any(a.get("id") == current_entry["id"] for a in day_acts_for_pairing):
        day_acts_for_pairing.append(current_entry)
    else:
        day_acts_for_pairing = [
            current_entry if a.get("id") == current_entry["id"] else a
            for a in day_acts_for_pairing
        ]
    paired_sessions = detect_paired_sessions(day_acts_for_pairing, focus_activity_id=walk_meta.get("id"))

    trend_rows: list[dict] = []
    current_summary = stress_analytics.get("summary") or {}
    if current_summary.get("score") is not None:
        trend_rows.append({
            "walk_id": walk_meta.get("id"),
            "date": walk_meta.get("date"),
            "name": walk_name or walk_meta.get("date") or walk_meta.get("id"),
            "start_time": walk_meta.get("start_time") or (activity_points[0]["timestamp_iso"] if activity_points else None),
            "sport_type": sport_type,
            "modality": modality,
            "score": current_summary.get("score"),
            "band": current_summary.get("band"),
            "elevated_minutes": current_summary.get("elevated_minutes"),
            "distance_km": metrics.get("distance_km"),
        })

    for other_walk_dir in other_walk_dirs:
        if other_walk_dir == walk_dir:
            continue
        other_summary = compute_stress_summary_for_walk_dir(other_walk_dir, load_walk_meta_fn, hr_basis=hr_basis)
        if other_summary is not None:
            trend_rows.append(other_summary)

    trend_rows.sort(key=lambda r: (r.get("start_time") or "", r.get("date") or "", r.get("walk_id") or ""))

    payload = {
        "sport_type": sport_type,
        "sub_sport": sub_sport,
        "modality": modality,
        "modality_auto": modality_auto,
        "modality_override": modality_override,
        "modality_source": modality_source,
        "is_indoor": is_indoor,
        "xAxisMode": x_axis_mode,
        "activityTimeStart": 0.0 if activity_points else None,
        "activityTimeEnd": activity_duration_min if activity_points else None,
        "chartTimeStart": chart_time_start,
        "chartTimeEnd": chart_time_end,
        "hrAvailable": hr_available,
        "hrBasis": hr_basis,
        "telemetrySummary": telemetry_summary,
        "pairedSessions": paired_sessions,
        "activity": activity_series,
        "bg": bg_points,
        "basal": basal_points,
        "bolus": bolus_events,
        "phaseAnalytics": phase_analytics,
        "intensityAnalytics": intensity_analytics,
        "sensorGaps": sensor_gaps,
        "recoveryPhases": recovery_phases,
        "riskProfile": risk_profile,
        "smartguard": {
            "events": smartguard_events,
            "summary": smartguard_summary,
        },
        "weather": weather_points,
        "windProfile": weather_effort["wind_profile"],
        "windRose": weather_effort["wind_rose"],
        "stressAnalytics": stress_analytics,
        "insulinStressEffect": insulin_stress_effect,
        "stressTrend": trend_rows,
        "mapTrack": map_track,
        "mapHourMarkers": map_hour_markers,
        "timeMarkers": time_markers,
        "walkDistanceStart": 0.0 if has_positive_distance else None,
        "walkDistanceEnd": walk_distance_end if has_positive_distance else None,
        "chartDistanceStart": chart_distance_start,
        "chartDistanceEnd": chart_distance_end,
    }

    metrics.update(_weather_metrics(weather_points))
    metrics.update({
        "sport_type": sport_type,
        "sub_sport": sub_sport,
        "modality": modality,
        "is_indoor": is_indoor,
        "avg_pace_min_km": telemetry_summary.get("avg_pace_min_km"),
        "avg_speed_kph": telemetry_summary.get("avg_speed_kph"),
        "headwind_exposure_pct": weather_effort.get("headwind_exposure_pct"),
        "headwind_avg_kph": weather_effort.get("headwind_avg_kph"),
        "tailwind_avg_kph": weather_effort.get("tailwind_avg_kph"),
        "weather_stress_score": weather_effort.get("weather_stress_score"),
        "weather_stress_band": weather_effort.get("weather_stress_band"),
        "hr_decoupling_score": stress_analytics["summary"].get("score"),
        "hr_decoupling_band": stress_analytics["summary"].get("band"),
        "hr_elevated_minutes": stress_analytics["summary"].get("elevated_minutes"),
        "insulin_stress_multiplier": insulin_stress_effect["summary"].get("stress_multiplier"),
        "insulin_stress_band": insulin_stress_effect["summary"].get("band"),
        "insulin_iob_overlap_minutes": insulin_stress_effect["summary"].get("overlap_minutes"),
        "insulin_iob_weighted_overlap_minutes": insulin_stress_effect["summary"].get("weighted_overlap_minutes"),
        "smartguard_event_count": smartguard_summary.get("event_count"),
        "smartguard_predicted_low_suspend_count": smartguard_summary.get("predicted_low_suspend_count"),
        "smartguard_suspend_count": smartguard_summary.get("suspend_count"),
        "smartguard_resume_count": smartguard_summary.get("resume_count"),
        "smartguard_active": smartguard_summary.get("any_activity"),
    })

    # Update walk_meta copy with resolved sport/modality/indoor for cache storage
    walk_meta["sport_type"] = sport_type
    walk_meta["sub_sport"] = sub_sport
    walk_meta["modality"] = modality
    walk_meta["is_indoor"] = is_indoor

    route_fingerprint = (
        _compute_route_fingerprint(map_track, metrics.get("distance_km"))
        if (not is_indoor and map_track and has_positive_distance)
        else None
    )
    route_series = (
        _compute_route_series(activity_points, bg_points, weather_points, metrics["distance_km"])
        if route_fingerprint and metrics.get("distance_km")
        else None
    )

    return date, walk_name, payload, metrics, route_fingerprint, route_series
