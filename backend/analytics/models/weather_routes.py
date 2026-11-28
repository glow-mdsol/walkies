"""Weather fetch/interpolation, headwind effort scoring, and route fingerprinting & clustering."""

from __future__ import annotations

import json
import math
import urllib.parse
import urllib.request
from datetime import datetime, timezone


def _fetch_open_meteo_weather(
    latitude: float,
    longitude: float,
    start_dt: datetime,
    end_dt: datetime,
) -> list[dict]:
    if start_dt.tzinfo is None:
        start_dt = start_dt.replace(tzinfo=timezone.utc)
    if end_dt.tzinfo is None:
        end_dt = end_dt.replace(tzinfo=timezone.utc)

    params = {
        "latitude": f"{latitude:.6f}",
        "longitude": f"{longitude:.6f}",
        "start_date": start_dt.date().isoformat(),
        "end_date": end_dt.date().isoformat(),
        "hourly": "temperature_2m,apparent_temperature,wind_speed_10m,wind_direction_10m",
        "timezone": "UTC",
    }
    url = f"https://archive-api.open-meteo.com/v1/archive?{urllib.parse.urlencode(params)}"

    try:
        with urllib.request.urlopen(url, timeout=12) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except Exception:
        return []

    hourly = payload.get("hourly") or {}
    times = hourly.get("time") or []
    temps = hourly.get("temperature_2m") or []
    apparent = hourly.get("apparent_temperature") or []
    wind = hourly.get("wind_speed_10m") or []
    wind_dir = hourly.get("wind_direction_10m") or []

    rows: list[dict] = []
    for i, time_text in enumerate(times):
        try:
            ts = datetime.fromisoformat(time_text)
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
        except ValueError:
            continue

        if ts < start_dt or ts > end_dt:
            continue

        rows.append({
            "timestamp": ts.isoformat(),
            "temp_c": temps[i] if i < len(temps) else None,
            "apparent_c": apparent[i] if i < len(apparent) else None,
            "wind_kph": wind[i] if i < len(wind) else None,
            "wind_dir_deg": wind_dir[i] if i < len(wind_dir) else None,
        })
    return rows


def _weather_metrics(weather_points: list[dict]) -> dict:
    if not weather_points:
        return {"temp_avg_c": None, "temp_min_c": None, "temp_max_c": None, "wind_avg_kph": None}

    temps = [float(p["temp_c"]) for p in weather_points if p.get("temp_c") is not None]
    winds = [float(p["wind_kph"]) for p in weather_points if p.get("wind_kph") is not None]
    return {
        "temp_avg_c": (sum(temps) / len(temps)) if temps else None,
        "temp_min_c": min(temps) if temps else None,
        "temp_max_c": max(temps) if temps else None,
        "wind_avg_kph": (sum(winds) / len(winds)) if winds else None,
    }


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lon2 - lon1)
    a = math.sin(d_phi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2.0) ** 2
    return 2.0 * r * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))


def _bearing_deg(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    lam1 = math.radians(lon1)
    lam2 = math.radians(lon2)
    y = math.sin(lam2 - lam1) * math.cos(phi2)
    x = math.cos(phi1) * math.sin(phi2) - math.sin(phi1) * math.cos(phi2) * math.cos(lam2 - lam1)
    return (math.degrees(math.atan2(y, x)) + 360.0) % 360.0


def _ang_diff_deg(a: float, b: float) -> float:
    return ((a - b + 180.0) % 360.0) - 180.0


def _compute_route_fingerprint(map_track: list[list[float]], distance_km: float | None) -> dict | None:
    if not map_track or len(map_track) < 2 or not distance_km:
        return None
    lats = [p[0] for p in map_track]
    lons = [p[1] for p in map_track]
    step = max(1, len(map_track) // 40)
    simplified = [[round(p[0], 6), round(p[1], 6)] for p in map_track[::step]]
    last = [round(map_track[-1][0], 6), round(map_track[-1][1], 6)]
    if simplified[-1] != last:
        simplified.append(last)
    return {
        "start_lat": round(map_track[0][0], 6),
        "start_lon": round(map_track[0][1], 6),
        "end_lat": round(map_track[-1][0], 6),
        "end_lon": round(map_track[-1][1], 6),
        "distance_km": round(distance_km, 2),
        "bbox": [round(min(lats), 5), round(min(lons), 5), round(max(lats), 5), round(max(lons), 5)],
        "simplified_track": simplified,
    }


def _longest_shared_segment_km(
    track_a: list[list[float]],
    dist_a: float,
    track_b: list[list[float]],
    threshold_km: float = 0.25,
) -> float:
    """Length of the longest contiguous run of track_a points each within threshold_km of some point on track_b."""
    if not track_a or not track_b or not dist_a or len(track_a) < 2:
        return 0.0
    km_per_pt = dist_a / (len(track_a) - 1)
    max_run = 0
    cur = 0
    for pa in track_a:
        if any(_haversine_km(pa[0], pa[1], pb[0], pb[1]) <= threshold_km for pb in track_b):
            cur += 1
            max_run = max(max_run, cur)
        else:
            cur = 0
    return max_run * km_per_pt


def _routes_similar(a: dict, b: dict) -> bool:
    if _haversine_km(a["start_lat"], a["start_lon"], b["start_lat"], b["start_lon"]) > 0.5:
        return False
    track_a = a.get("simplified_track") or []
    track_b = b.get("simplified_track") or []
    if track_a and track_b:
        dist_a = a.get("distance_km") or 0.0
        dist_b = b.get("distance_km") or 0.0
        seg_ab = _longest_shared_segment_km(track_a, dist_a, track_b)
        seg_ba = _longest_shared_segment_km(track_b, dist_b, track_a)
        return max(seg_ab, seg_ba) >= 3.0
    if not a.get("distance_km") or not b.get("distance_km"):
        return False
    if _haversine_km(a["end_lat"], a["end_lon"], b["end_lat"], b["end_lon"]) > 0.3:
        return False
    avg = (a["distance_km"] + b["distance_km"]) / 2
    return abs(a["distance_km"] - b["distance_km"]) / avg <= 0.20


def _build_route_groups(rows: list[dict]) -> list[list[dict]]:
    """Union-find clustering of walks by route overlap. Returns groups of ≥2 walks, oldest-first."""
    n = len(rows)
    parent = list(range(n))

    def find(i: int) -> int:
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    def union(i: int, j: int) -> None:
        parent[find(i)] = find(j)

    for i in range(n):
        for j in range(i + 1, n):
            if _routes_similar(rows[i]["route_fingerprint"], rows[j]["route_fingerprint"]):
                union(i, j)

    buckets: dict[int, list[dict]] = {}
    for i, row in enumerate(rows):
        buckets.setdefault(find(i), []).append(row)

    result = []
    for group_rows in buckets.values():
        if len(group_rows) >= 2:
            result.append(
                sorted(group_rows, key=lambda r: (r.get("start_time") or "", r.get("date") or "", r.get("walk_id") or ""))
            )
    return result


def _sample_at_distances(pairs: list[tuple[float, float]], sample_dists: list[float]) -> list[float | None]:
    if not pairs:
        return [None] * len(sample_dists)
    pairs = sorted(pairs, key=lambda p: p[0])
    xs = [p[0] for p in pairs]
    ys = [p[1] for p in pairs]
    result: list[float | None] = []
    for d in sample_dists:
        if d <= xs[0]:
            result.append(round(ys[0], 2))
        elif d >= xs[-1]:
            result.append(round(ys[-1], 2))
        else:
            lo, hi = 0, len(xs) - 1
            while lo < hi - 1:
                mid = (lo + hi) // 2
                if xs[mid] <= d:
                    lo = mid
                else:
                    hi = mid
            t = (d - xs[lo]) / (xs[hi] - xs[lo]) if xs[hi] != xs[lo] else 0.0
            result.append(round(ys[lo] + t * (ys[hi] - ys[lo]), 2))
    return result


def _compute_route_series(
    activity_points: list[dict],
    bg_points: list[dict],
    weather_points: list[dict],
    distance_km: float,
) -> dict:
    n = 50
    dists = [round(i * distance_km / (n - 1), 3) for i in range(n)]
    hr_pairs = [
        (p["distance_m"] / 1000.0, p["hr"])
        for p in activity_points
        if p.get("distance_m") is not None and p.get("hr") is not None
    ]
    alt_pairs = [
        (p["distance_m"] / 1000.0, p["altitude_m"])
        for p in activity_points
        if p.get("distance_m") is not None and p.get("altitude_m") is not None
    ]
    bg_pairs = [
        (p["distance_km"], p["bg"])
        for p in bg_points
        if p.get("distance_km") is not None and p.get("bg") is not None and p["distance_km"] >= 0
    ]
    temp_pairs = [(p["distance_km"], p["temp_c"]) for p in weather_points if p.get("temp_c") is not None]
    wind_pairs = [(p["distance_km"], p["wind_kph"]) for p in weather_points if p.get("wind_kph") is not None]
    return {
        "distances": dists,
        "hr": _sample_at_distances(hr_pairs, dists),
        "altitude_m": _sample_at_distances(alt_pairs, dists),
        "bg": _sample_at_distances(bg_pairs, dists),
        "temp_c": _sample_at_distances(temp_pairs, dists),
        "wind_kph": _sample_at_distances(wind_pairs, dists),
    }


def _weather_interp(ts: float, weather_pairs: list[tuple[float, dict]]) -> dict | None:
    if not weather_pairs:
        return None
    if ts <= weather_pairs[0][0]:
        return weather_pairs[0][1]
    if ts >= weather_pairs[-1][0]:
        return weather_pairs[-1][1]

    lo, hi = 0, len(weather_pairs) - 1
    while lo < hi - 1:
        mid = (lo + hi) // 2
        if weather_pairs[mid][0] <= ts:
            lo = mid
        else:
            hi = mid

    t0, w0 = weather_pairs[lo]
    t1, w1 = weather_pairs[hi]
    if t1 == t0:
        return w0

    frac = (ts - t0) / (t1 - t0)
    out: dict = {}
    for key in ("temp_c", "apparent_c", "wind_kph", "wind_dir_deg"):
        v0 = w0.get(key)
        v1 = w1.get(key)
        if v0 is None and v1 is None:
            out[key] = None
        elif v0 is None:
            out[key] = v1
        elif v1 is None:
            out[key] = v0
        elif key == "wind_dir_deg":
            delta = _ang_diff_deg(float(v1), float(v0))
            out[key] = (float(v0) + frac * delta) % 360.0
        else:
            out[key] = float(v0) + frac * (float(v1) - float(v0))
    return out


def _weather_effort_analytics(activity_points: list[dict], weather_points: list[dict], duration_h: float | None) -> dict:
    if len(activity_points) < 2 or not weather_points:
        return {
            "headwind_exposure_pct": None,
            "headwind_avg_kph": None,
            "tailwind_avg_kph": None,
            "weather_stress_score": None,
            "weather_stress_band": None,
            "wind_rose": [],
            "wind_profile": [],
        }

    weather_pairs: list[tuple[float, dict]] = []
    for row in weather_points:
        try:
            ts = datetime.fromisoformat(row["timestamp"]).timestamp()
        except (KeyError, ValueError):
            continue
        weather_pairs.append((ts, row))
    weather_pairs.sort(key=lambda x: x[0])
    if not weather_pairs:
        return {
            "headwind_exposure_pct": None,
            "headwind_avg_kph": None,
            "tailwind_avg_kph": None,
            "weather_stress_score": None,
            "weather_stress_band": None,
            "wind_rose": [],
            "wind_profile": [],
        }

    rose_bins = [0.0] * 8
    total_km = 0.0
    headwind_km = 0.0
    headwind_sum = 0.0
    tailwind_sum = 0.0
    wind_profile: list[dict] = []

    for i in range(1, len(activity_points)):
        a = activity_points[i - 1]
        b = activity_points[i]
        if a.get("lat") is None or a.get("lon") is None or b.get("lat") is None or b.get("lon") is None:
            continue
        if a.get("timestamp") is None or b.get("timestamp") is None:
            continue

        seg_km = None
        if a.get("distance_m") is not None and b.get("distance_m") is not None:
            d = float(b["distance_m"]) - float(a["distance_m"])
            if d > 0:
                seg_km = d / 1000.0
        if seg_km is None:
            seg_km = _haversine_km(float(a["lat"]), float(a["lon"]), float(b["lat"]), float(b["lon"]))
        if seg_km <= 0:
            continue

        mid_ts = (float(a["timestamp"]) + float(b["timestamp"])) / 2.0
        weather = _weather_interp(mid_ts, weather_pairs)
        if not weather:
            continue

        wind_kph = weather.get("wind_kph")
        wind_dir = weather.get("wind_dir_deg")
        if wind_kph is None or wind_dir is None:
            continue

        heading = _bearing_deg(float(a["lat"]), float(a["lon"]), float(b["lat"]), float(b["lon"]))
        alignment = math.cos(math.radians(_ang_diff_deg(heading, float(wind_dir))))
        signed_component = float(wind_kph) * alignment
        head_component = max(signed_component, 0.0)
        tail_component = max(-signed_component, 0.0)

        total_km += seg_km
        headwind_sum += head_component * seg_km
        tailwind_sum += tail_component * seg_km
        if head_component >= 2.0:
            headwind_km += seg_km

        bin_index = int(((float(wind_dir) % 360.0) + 22.5) // 45.0) % 8
        rose_bins[bin_index] += seg_km

        wind_profile.append({
            "distance_km": (float(b["distance_m"]) / 1000.0) if b.get("distance_m") is not None else None,
            "headwind_kph": head_component,
            "tailwind_kph": tail_component,
        })

    if total_km <= 0:
        return {
            "headwind_exposure_pct": None,
            "headwind_avg_kph": None,
            "tailwind_avg_kph": None,
            "weather_stress_score": None,
            "weather_stress_band": None,
            "wind_rose": [],
            "wind_profile": wind_profile,
        }

    headwind_avg = headwind_sum / total_km
    tailwind_avg = tailwind_sum / total_km
    headwind_exposure_pct = (headwind_km / total_km) * 100.0

    temps_apparent = [float(p["apparent_c"]) for p in weather_points if p.get("apparent_c") is not None]
    apparent_avg = (sum(temps_apparent) / len(temps_apparent)) if temps_apparent else None
    apparent_max = max(temps_apparent) if temps_apparent else None
    duration_term = min(duration_h or 0.0, 8.0) * 2.0
    heat_term = (max((apparent_avg or 0.0) - 15.0, 0.0) * 2.0) + (max((apparent_max or 0.0) - 22.0, 0.0) * 1.5)
    wind_term = headwind_avg * 1.2
    stress_score = max(0.0, min(100.0, heat_term + wind_term + duration_term))
    if stress_score < 25.0:
        stress_band = "Low"
    elif stress_score < 50.0:
        stress_band = "Moderate"
    elif stress_score < 75.0:
        stress_band = "High"
    else:
        stress_band = "Very High"

    compass = ["N", "NE", "E", "SE", "S", "SW", "W", "NW"]
    wind_rose = [
        {"dir": compass[i], "distance_km": rose_bins[i], "pct": (rose_bins[i] / total_km) * 100.0}
        for i in range(8)
    ]

    return {
        "headwind_exposure_pct": headwind_exposure_pct,
        "headwind_avg_kph": headwind_avg,
        "tailwind_avg_kph": tailwind_avg,
        "weather_stress_score": stress_score,
        "weather_stress_band": stress_band,
        "wind_rose": wind_rose,
        "wind_profile": wind_profile,
    }
