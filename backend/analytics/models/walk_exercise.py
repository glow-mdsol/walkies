"""Walk-level physiological, glycemic, stress decoupling, and exercise risk analytics."""

from __future__ import annotations

import math
from datetime import datetime, timedelta, timezone

from analytics.models.weather_routes import _haversine_km, _weather_interp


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


def _summary_metrics(activity_points: list[dict], bg_points: list[dict], bolus_events: list[dict]) -> dict:
    if not activity_points:
        return {
            'distance_km': None,
            'duration_h': None,
            'avg_hr': None,
            'bg_delta': None,
            'tir_pct': None,
            'hypos': 0,
            'bolus_units': sum(item['units'] for item in bolus_events),
        }

    distances = [p['distance_m'] for p in activity_points if p.get('distance_m') is not None]
    distance_km = None
    if distances:
        distance_km = (max(distances) - min(distances)) / 1000.0

    start_dt = datetime.fromisoformat(activity_points[0]['timestamp_iso'])
    end_dt = datetime.fromisoformat(activity_points[-1]['timestamp_iso'])
    duration_h = max((end_dt - start_dt).total_seconds(), 0) / 3600.0

    hr_values = [p['hr'] for p in activity_points if p.get('hr') is not None]
    avg_hr = sum(hr_values) / len(hr_values) if hr_values else None

    window_bg = []
    for point in bg_points:
        ts = datetime.fromisoformat(point['timestamp'])
        if start_dt <= ts <= end_dt:
            window_bg.append(point['bg'])

    bg_delta = None
    if len(window_bg) >= 2:
        bg_delta = window_bg[-1] - window_bg[0]

    in_range = [v for v in window_bg if 4.0 <= v <= 8.0]
    tir_pct = (len(in_range) / len(window_bg) * 100.0) if window_bg else None
    hypos = sum(1 for v in window_bg if v <= 3.9)

    bolus_total = 0.0
    for bolus in bolus_events:
        ts = datetime.fromisoformat(bolus['timestamp'])
        if start_dt <= ts <= end_dt:
            bolus_total += bolus['units']

    return {
        'distance_km': distance_km,
        'duration_h': duration_h,
        'avg_hr': avg_hr,
        'bg_delta': bg_delta,
        'tir_pct': tir_pct,
        'hypos': hypos,
        'bolus_units': bolus_total,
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
        return {'phases': [], 'during_slope_per_hour': None}

    walk_start = datetime.fromisoformat(activity_points[0]['timestamp_iso'])
    walk_end = datetime.fromisoformat(activity_points[-1]['timestamp_iso'])
    phase_defs = [
        ('pre', 'Pre (60m)', walk_start - timedelta(minutes=60), walk_start),
        ('during', 'During Walk', walk_start, walk_end),
        ('post', 'Post (120m)', walk_end, walk_end + timedelta(minutes=120)),
    ]

    all_bg: list[tuple[datetime, float]] = []
    for point in bg_points:
        try:
            point_dt = datetime.fromisoformat(point['timestamp'])
            point_bg = float(point['bg'])
        except (KeyError, ValueError, TypeError):
            continue
        all_bg.append((point_dt, point_bg))

    phases = []
    for key, label, start_dt, end_dt in phase_defs:
        phase_bg = [(ts, bg) for ts, bg in all_bg if start_dt <= ts <= end_dt]
        slope = _bg_slope_per_hour(phase_bg)
        delta = (phase_bg[-1][1] - phase_bg[0][1]) if len(phase_bg) >= 2 else None
        phases.append({
            'key': key,
            'label': label,
            'count': len(phase_bg),
            'delta': delta,
            'slope_per_hour': slope,
        })

    during = next((p for p in phases if p['key'] == 'during'), None)
    return {
        'phases': phases,
        'during_slope_per_hour': during['slope_per_hour'] if during else None,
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


def _hr_zone_label(hr: float) -> str:
    if hr < 110:
        return '<110'
    if hr < 130:
        return '110-129'
    if hr < 150:
        return '130-149'
    return '150+'


def _intensity_glucose_analytics(activity_points: list[dict], bg_points: list[dict]) -> list[dict]:
    zone_order = ['<110', '110-129', '130-149', '150+']
    zone_stats = {
        zone: {'minutes': 0.0, 'bg_values': [], 'points': []}
        for zone in zone_order
    }

    bg_pairs: list[tuple[float, float]] = []
    for point in bg_points:
        try:
            ts = datetime.fromisoformat(point['timestamp']).timestamp()
            bg = float(point['bg'])
        except (KeyError, ValueError, TypeError):
            continue
        bg_pairs.append((ts, bg))
    bg_pairs.sort(key=lambda x: x[0])

    walk_points: list[tuple[float, float]] = []
    for point in activity_points:
        if point.get('hr') is None:
            continue
        try:
            ts = datetime.fromisoformat(point['timestamp_iso']).timestamp()
            hr = float(point['hr'])
        except (KeyError, ValueError, TypeError):
            continue
        walk_points.append((ts, hr))
    walk_points.sort(key=lambda x: x[0])

    if not walk_points or not bg_pairs:
        return []

    for idx, (ts, hr) in enumerate(walk_points):
        zone = _hr_zone_label(hr)
        bg_val = _interp_bg(ts, bg_pairs)
        if bg_val is not None:
            zone_stats[zone]['bg_values'].append(bg_val)
            zone_stats[zone]['points'].append((ts, bg_val))

        if idx < len(walk_points) - 1:
            dt_mins = max((walk_points[idx + 1][0] - ts) / 60.0, 0.0)
            zone_stats[zone]['minutes'] += dt_mins

    results = []
    for zone in zone_order:
        stat = zone_stats[zone]
        vals = stat['bg_values']
        bg_std = None
        if len(vals) >= 2:
            mean = sum(vals) / len(vals)
            bg_std = math.sqrt(sum((v - mean) ** 2 for v in vals) / len(vals))

        zone_slope = _bg_slope_per_hour([
            (datetime.fromtimestamp(ts, tz=timezone.utc), bg)
            for ts, bg in stat['points']
        ])

        results.append({
            'zone': zone,
            'minutes': stat['minutes'],
            'samples': len(vals),
            'bg_std': bg_std,
            'bg_slope_per_hour': zone_slope,
        })
    return results


def _stress_decoupling_analytics(activity_points: list[dict], weather_points: list[dict]) -> dict:
    if len(activity_points) < 3:
        return {
            'series': [],
            'episodes': [],
            'summary': {
                'score': None,
                'band': None,
                'elevated_minutes': None,
                'elevated_pct': None,
                'max_residual_bpm': None,
            },
            'defaults': {'smoothing_points': 5, 'threshold_bpm': 8.0},
        }

    weather_pairs: list[tuple[float, dict]] = []
    for row in weather_points:
        try:
            ts = datetime.fromisoformat(row['timestamp']).timestamp()
        except (KeyError, ValueError):
            continue
        weather_pairs.append((ts, row))
    weather_pairs.sort(key=lambda x: x[0])

    samples: list[dict] = []
    for i in range(1, len(activity_points)):
        prev = activity_points[i - 1]
        curr = activity_points[i]

        if prev.get('timestamp') is None or curr.get('timestamp') is None:
            continue
        if prev.get('hr') is None or curr.get('hr') is None:
            continue

        dt_s = float(curr['timestamp']) - float(prev['timestamp'])
        if dt_s <= 0 or dt_s > 120:
            continue

        dist_m = None
        if prev.get('distance_m') is not None and curr.get('distance_m') is not None:
            delta_m = float(curr['distance_m']) - float(prev['distance_m'])
            if delta_m > 0:
                dist_m = delta_m
        if dist_m is None and prev.get('lat') is not None and prev.get('lon') is not None and curr.get('lat') is not None and curr.get('lon') is not None:
            dist_m = _haversine_km(float(prev['lat']), float(prev['lon']), float(curr['lat']), float(curr['lon'])) * 1000.0
        if dist_m is None or dist_m <= 0:
            continue

        speed_kph = (dist_m / dt_s) * 3.6
        if speed_kph <= 0:
            continue

        grade_pct = 0.0
        if prev.get('altitude_m') is not None and curr.get('altitude_m') is not None and dist_m >= 20.0:
            grade_pct = ((float(curr['altitude_m']) - float(prev['altitude_m'])) / dist_m) * 100.0
            grade_pct = max(-12.0, min(12.0, grade_pct))

        mid_ts = (float(prev['timestamp']) + float(curr['timestamp'])) / 2.0
        wx = _weather_interp(mid_ts, weather_pairs) if weather_pairs else None
        apparent_c = None
        if wx is not None and wx.get('apparent_c') is not None:
            apparent_c = float(wx['apparent_c'])

        heat_load = max((apparent_c or 18.0) - 18.0, 0.0)
        uphill_load = max(grade_pct, 0.0)
        effort_index = speed_kph + (0.7 * uphill_load) + (0.25 * heat_load)

        hr = float(curr['hr'])
        distance_km = (float(curr['distance_m']) / 1000.0) if curr.get('distance_m') is not None else None
        samples.append({
            'timestamp': curr['timestamp_iso'],
            'distance_km': distance_km,
            'hr': hr,
            'effort_index': effort_index,
            'dt_s': dt_s,
        })

    if len(samples) < 8:
        return {
            'series': [],
            'episodes': [],
            'summary': {
                'score': None,
                'band': None,
                'elevated_minutes': None,
                'elevated_pct': None,
                'max_residual_bpm': None,
            },
            'defaults': {'smoothing_points': 5, 'threshold_bpm': 8.0},
        }

    mean_effort = sum(s['effort_index'] for s in samples) / len(samples)
    mean_hr = sum(s['hr'] for s in samples) / len(samples)
    var_effort = sum((s['effort_index'] - mean_effort) ** 2 for s in samples)
    cov = sum((s['effort_index'] - mean_effort) * (s['hr'] - mean_hr) for s in samples)

    slope = (cov / var_effort) if var_effort > 1e-6 else 0.0
    intercept = mean_hr - slope * mean_effort

    for idx, sample in enumerate(samples):
        expected_hr = intercept + slope * sample['effort_index']
        residual = sample['hr'] - expected_hr
        start = max(0, idx - 2)
        end = min(len(samples), idx + 3)
        smooth = sum(samples[j].get('residual_raw', residual) for j in range(start, end)) / (end - start)
        sample['expected_hr'] = expected_hr
        sample['residual_raw'] = residual
        sample['residual_bpm'] = smooth

    elevated_secs = 0.0
    max_residual = max(sample['residual_bpm'] for sample in samples)
    episode_start = None
    episodes: list[dict] = []

    for sample in samples:
        elevated = sample['residual_bpm'] >= 8.0
        sample['flag_elevated'] = elevated
        if elevated:
            elevated_secs += sample['dt_s']
            if episode_start is None:
                episode_start = sample
        elif episode_start is not None:
            episodes.append({'start': episode_start['timestamp'], 'end': sample['timestamp']})
            episode_start = None

    if episode_start is not None:
        episodes.append({'start': episode_start['timestamp'], 'end': samples[-1]['timestamp']})

    total_secs = sum(s['dt_s'] for s in samples)
    elevated_pct = (elevated_secs / total_secs) * 100.0 if total_secs > 0 else 0.0
    elevated_minutes = elevated_secs / 60.0

    score = min(100.0, max(0.0, elevated_pct * 1.2 + max(max_residual - 6.0, 0.0) * 4.0))
    if score < 20.0:
        band = 'Low'
    elif score < 45.0:
        band = 'Moderate'
    elif score < 70.0:
        band = 'High'
    else:
        band = 'Very High'

    return {
        'series': [
            {
                'timestamp': s['timestamp'],
                'distance_km': s['distance_km'],
                'hr': s['hr'],
                'expected_hr': s['expected_hr'],
                'residual_raw': s['residual_raw'],
                'residual_bpm': s['residual_bpm'],
                'flag_elevated': s['flag_elevated'],
            }
            for s in samples if s['distance_km'] is not None
        ],
        'episodes': episodes,
        'summary': {
            'score': score,
            'band': band,
            'elevated_minutes': elevated_minutes,
            'elevated_pct': elevated_pct,
            'max_residual_bpm': max_residual,
        },
        'defaults': {'smoothing_points': 5, 'threshold_bpm': 8.0},
    }


def _insulin_stress_effect_analytics(
    activity_points: list[dict],
    bolus_events_all: list[dict],
    weather_points: list[dict],
) -> dict:
    """
    Heuristic proxy for exercise-related insulin potentiation during active bolus windows.
    Non-diagnostic and intended for trend tracking only.
    """
    if len(activity_points) < 3:
        return {
            'series': [],
            'summary': {
                'stress_multiplier': None,
                'band': None,
                'overlap_minutes': None,
                'weighted_overlap_minutes': None,
                'peak_iob_units_proxy': None,
                'peak_stress_index': None,
            },
            'defaults': {
                'iob_window_minutes': 240,
                'max_hr_reference': 175,
            },
        }

    weather_pairs: list[tuple[float, dict]] = []
    for row in weather_points:
        try:
            ts = datetime.fromisoformat(row['timestamp']).timestamp()
        except (KeyError, ValueError):
            continue
        weather_pairs.append((ts, row))
    weather_pairs.sort(key=lambda x: x[0])

    bolus_rows: list[tuple[float, float]] = []
    for row in bolus_events_all:
        try:
            ts = datetime.fromisoformat(row['timestamp']).timestamp()
            units = float(row['units'])
        except (KeyError, TypeError, ValueError):
            continue
        if units > 0:
            bolus_rows.append((ts, units))
    bolus_rows.sort(key=lambda x: x[0])

    if not bolus_rows:
        return {
            'series': [],
            'summary': {
                'stress_multiplier': None,
                'band': None,
                'overlap_minutes': 0.0,
                'weighted_overlap_minutes': 0.0,
                'peak_iob_units_proxy': 0.0,
                'peak_stress_index': None,
            },
            'defaults': {
                'iob_window_minutes': 240,
                'max_hr_reference': 175,
            },
        }

    iob_window_s = 4.0 * 3600.0
    max_hr_reference = 175.0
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

        if prev.get('timestamp') is None or curr.get('timestamp') is None:
            continue
        if curr.get('hr') is None:
            continue

        dt_s = float(curr['timestamp']) - float(prev['timestamp'])
        if dt_s <= 0 or dt_s > 180:
            continue
        dt_min = dt_s / 60.0

        dist_m = None
        if prev.get('distance_m') is not None and curr.get('distance_m') is not None:
            delta_m = float(curr['distance_m']) - float(prev['distance_m'])
            if delta_m > 0:
                dist_m = delta_m
        if dist_m is None and prev.get('lat') is not None and prev.get('lon') is not None and curr.get('lat') is not None and curr.get('lon') is not None:
            dist_m = _haversine_km(float(prev['lat']), float(prev['lon']), float(curr['lat']), float(curr['lon'])) * 1000.0
        if dist_m is None or dist_m <= 0:
            continue

        grade_pct = 0.0
        if prev.get('altitude_m') is not None and curr.get('altitude_m') is not None and dist_m >= 20.0:
            grade_pct = ((float(curr['altitude_m']) - float(prev['altitude_m'])) / dist_m) * 100.0

        mid_ts = (float(prev['timestamp']) + float(curr['timestamp'])) / 2.0

        iob_units_proxy = 0.0
        for bolus_ts, bolus_units in bolus_rows:
            elapsed = mid_ts - bolus_ts
            if elapsed < 0 or elapsed > iob_window_s:
                continue
            remaining = 1.0 - (elapsed / iob_window_s)
            iob_units_proxy += bolus_units * max(remaining, 0.0)

        if iob_units_proxy < 0.05:
            continue

        hr = float(curr['hr'])
        hr_load = max(min((hr - 95.0) / (max_hr_reference - 95.0), 1.4), 0.0)
        uphill_load = max(min(grade_pct / 8.0, 1.0), 0.0)

        wx = _weather_interp(mid_ts, weather_pairs) if weather_pairs else None
        apparent_c = float(wx['apparent_c']) if wx and wx.get('apparent_c') is not None else None
        heat_load = max(min(((apparent_c or 18.0) - 18.0) / 10.0, 1.0), 0.0)

        stress_index = 1.0 + (0.45 * hr_load) + (0.20 * uphill_load) + (0.10 * heat_load)
        stress_index = max(0.8, min(1.9, stress_index))

        # Saturate at 3 U to prevent a single large bolus dominating the score.
        iob_weight = min(iob_units_proxy / 3.0, 1.0)
        overlap_minutes += dt_min
        weighted_overlap_minutes += dt_min * iob_weight
        weighted_stress_sum += dt_min * iob_weight * stress_index
        weighted_base_sum += dt_min * iob_weight

        peak_iob_units_proxy = max(peak_iob_units_proxy, iob_units_proxy)
        peak_stress_index = max(peak_stress_index, stress_index)

        series.append({
            'timestamp': curr['timestamp_iso'],
            'distance_km': (float(curr['distance_m']) / 1000.0) if curr.get('distance_m') is not None else None,
            'iob_units_proxy': iob_units_proxy,
            'stress_index': stress_index,
            'insulin_effect_index': stress_index * iob_weight,
        })

    if weighted_base_sum <= 0:
        return {
            'series': [row for row in series if row.get('distance_km') is not None],
            'summary': {
                'stress_multiplier': None,
                'band': None,
                'overlap_minutes': overlap_minutes,
                'weighted_overlap_minutes': weighted_overlap_minutes,
                'peak_iob_units_proxy': peak_iob_units_proxy,
                'peak_stress_index': peak_stress_index if peak_stress_index > 0 else None,
            },
            'defaults': {
                'iob_window_minutes': 240,
                'max_hr_reference': 175,
            },
        }

    multiplier = weighted_stress_sum / weighted_base_sum
    if multiplier < 1.10:
        band = 'Low'
    elif multiplier < 1.25:
        band = 'Moderate'
    elif multiplier < 1.40:
        band = 'High'
    else:
        band = 'Very High'

    return {
        'series': [row for row in series if row.get('distance_km') is not None],
        'summary': {
            'stress_multiplier': multiplier,
            'band': band,
            'overlap_minutes': overlap_minutes,
            'weighted_overlap_minutes': weighted_overlap_minutes,
            'peak_iob_units_proxy': peak_iob_units_proxy,
            'peak_stress_index': peak_stress_index,
        },
        'defaults': {
            'iob_window_minutes': 240,
            'max_hr_reference': 175,
        },
    }


def _sensor_gap_detection(activity_points: list[dict], bg_points_all: list[dict]) -> list[dict]:
    """Detect CGM sensor gaps > 15 min during the walk window."""
    if not activity_points or len(bg_points_all) < 2:
        return []

    walk_start = datetime.fromisoformat(activity_points[0]['timestamp_iso'])
    walk_end = datetime.fromisoformat(activity_points[-1]['timestamp_iso'])

    walk_bg_times: list[datetime] = []
    for p in bg_points_all:
        try:
            ts = datetime.fromisoformat(p['timestamp'])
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
                'start': walk_bg_times[i - 1].isoformat(),
                'end': walk_bg_times[i].isoformat(),
                'duration_min': round(gap.total_seconds() / 60.0, 1),
            })
    return gaps


def _extended_recovery_phases(activity_points: list[dict], bg_points_all: list[dict]) -> list[dict]:
    """BG in 0–2 h, 2–6 h, 6–12 h post-walk for delayed-hypo detection.

    Nocturnal hypo risk can persist 6–12 h after prolonged aerobic exercise.
    The 8.0 mmol/L threshold in the early window is the carbohydrate-intake
    trigger from Scott et al. 2021 (Lancet D&E 9:304-17).
    """
    if not activity_points:
        return []

    walk_end = datetime.fromisoformat(activity_points[-1]['timestamp_iso'])
    phase_defs = [
        ('post_0_2h',  '0–2 h post',  walk_end,                         walk_end + timedelta(hours=2)),
        ('post_2_6h',  '2–6 h post',  walk_end + timedelta(hours=2),    walk_end + timedelta(hours=6)),
        ('post_6_12h', '6–12 h post', walk_end + timedelta(hours=6),    walk_end + timedelta(hours=12)),
    ]

    all_bg: list[tuple[datetime, float]] = []
    for p in bg_points_all:
        try:
            all_bg.append((datetime.fromisoformat(p['timestamp']), float(p['bg'])))
        except (KeyError, ValueError, TypeError):
            continue

    phases: list[dict] = []
    for key, label, start_dt, end_dt in phase_defs:
        phase_bg = [(ts, bg) for ts, bg in all_bg if start_dt <= ts < end_dt]
        if not phase_bg:
            phases.append({
                'key': key, 'label': label, 'count': 0,
                'min_bg': None, 'mean_bg': None, 'hypos': 0, 'slope_per_hour': None,
            })
            continue
        values = [bg for _, bg in phase_bg]
        phases.append({
            'key': key,
            'label': label,
            'count': len(phase_bg),
            'min_bg': round(min(values), 2),
            'mean_bg': round(sum(values) / len(values), 2),
            'hypos': sum(1 for v in values if v <= 3.9),
            'slope_per_hour': _bg_slope_per_hour(phase_bg),
        })
    return phases


def _detect_ihe_bursts(activity_points: list[dict], max_hr_reference: float = 175.0) -> int:
    """Count intermittent high-intensity HR excursions (IHE) during the walk.

    IHE paper 2024 (doi:10.1016/j.diabres.2024.111631): short bursts at ≥85% HRmax
    interspersed in zone-2/3 aerobic work attenuate glucose drop by ~1.47 mmol/L
    vs continuous moderate exercise (CME).

    A burst is a contiguous run of activity_points where HR ≥ 85% HRmax lasting ≥ 10 s.
    """
    threshold = 0.85 * max_hr_reference
    pts = sorted(activity_points, key=lambda p: p['timestamp'])
    burst_count = 0
    in_burst = False
    burst_start_ts: float | None = None
    for p in pts:
        hr = p.get('hr')
        if hr is None:
            if in_burst:
                in_burst = False
            continue
        ts = float(p['timestamp'])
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
    if in_burst and burst_start_ts is not None:
        last_ts = float(pts[-1]['timestamp'])
        if last_ts - burst_start_ts >= 10.0:
            burst_count += 1
    return burst_count


def _exercise_risk_profile(
    activity_points: list[dict],
    bg_points_all: list[dict],
    metrics: dict,
    recovery_phases: list[dict],
    bolus_events_all: list[dict] | None = None,
) -> dict:
    """Evidence-based risk assessment and next-walk preparation guide.

    Clinical basis:
    - Riddell et al. 2017, PMID 28126459: intensity-stratified insulin/carb adjustments
    - Scott et al. 2021, Lancet D&E 9:304-17: post-exercise recovery protocol
    - Zaharieva et al. 2020, PMID 33011134: closed-loop exercise strategies
    - Boom et al. 2021, doi:10.1111/jdi.13356: IOB at walk-start risk
    - Parent et al. 2024, doi:10.1016/j.diabres.2024.111631: IHE burst protection
    """
    if not activity_points:
        return {}

    walk_start = datetime.fromisoformat(activity_points[0]['timestamp_iso'])
    walk_end   = datetime.fromisoformat(activity_points[-1]['timestamp_iso'])

    all_bg: list[tuple[datetime, float]] = []
    for p in bg_points_all:
        try:
            all_bg.append((datetime.fromisoformat(p['timestamp']), float(p['bg'])))
        except (KeyError, ValueError, TypeError):
            continue
    all_bg.sort(key=lambda x: x[0])

    def _nearest_bg(target: datetime, window_min: float = 20.0) -> float | None:
        w = timedelta(minutes=window_min)
        candidates = [(ts, bg) for ts, bg in all_bg if abs(ts - target) <= w]
        return min(candidates, key=lambda x: abs(x[0] - target))[1] if candidates else None

    bg_at_start = _nearest_bg(walk_start)
    bg_at_end   = _nearest_bg(walk_end)

    # N-02: First-30-min drop rate (Riddell 2017 / IHE 2024 — early descent is
    # the primary predictor of whether an episode reaches hypo).
    bg_at_30min = _nearest_bg(walk_start + timedelta(minutes=30), window_min=10.0)
    first_30_drop_rate: float | None = None
    rest_drop_rate: float | None = None
    first_30_flag: str | None = None
    if bg_at_start is not None and bg_at_30min is not None:
        first_30_drop_rate = round((bg_at_30min - bg_at_start) / 0.5, 2)  # mmol/L/h
        first_30_flag = 'rapid' if first_30_drop_rate < -2.0 else ('elevated' if first_30_drop_rate < -0.5 else 'normal')
    # Rest-of-walk rate: bg_at_30min → bg_at_end
    walk_duration_h = (walk_end - walk_start).total_seconds() / 3600.0
    if bg_at_30min is not None and bg_at_end is not None and walk_duration_h > 0.5:
        rest_h = walk_duration_h - 0.5
        if rest_h > 0.1:
            rest_drop_rate = round((bg_at_end - bg_at_30min) / rest_h, 2)

    # N-03: IHE burst detection (Parent et al. 2024).
    ihe_burst_count = _detect_ihe_bursts(activity_points)

    # N-04: Post-exercise hyperglycaemia (Scott 2021) — BG 8–12 mmol/L at walk end.
    post_exercise_hyper = (
        bg_at_end is not None and 8.0 < bg_at_end <= 12.0
    )

    # N-06: Nocturnal risk window end time (Scott 2021 — 6–12 h; use 12 h ceiling).
    risk_window_end_iso = (walk_end + timedelta(hours=12)).isoformat()

    # IOB at walk-start: linear decay model over 4 h (same as insulin_stress_effect).
    # Boom 2021: finishing a half-marathon safely required accounting for IOB before
    # the bolus preceding activity. Flag if > 1 U remains at walk start.
    iob_window_s = 4.0 * 3600.0
    iob_at_start: float | None = None
    iob_flag: str | None = None
    if bolus_events_all:
        ws_ts = walk_start.timestamp()
        iob_sum = 0.0
        for row in bolus_events_all:
            try:
                bolus_ts = datetime.fromisoformat(row['timestamp']).timestamp()
                units = float(row['units'])
            except (KeyError, ValueError, TypeError):
                continue
            elapsed = ws_ts - bolus_ts
            if elapsed < 0 or elapsed > iob_window_s:
                continue
            iob_sum += units * max(1.0 - (elapsed / iob_window_s), 0.0)
        iob_at_start = round(iob_sum, 2)
        if iob_at_start >= 2.0:
            iob_flag = 'high'
        elif iob_at_start >= 1.0:
            iob_flag = 'moderate'
        else:
            iob_flag = 'low'

    # Intensity by avg HR: Riddell 2017 Table 3 stratification
    avg_hr = metrics.get('avg_hr')
    if avg_hr is not None and avg_hr >= 130:
        intensity           = 'vigorous'
        bolus_reduction_pct = 75
        basal_reduction_pct = 80
        carbs_per_hour_g    = 30
    elif avg_hr is not None and avg_hr >= 110:
        intensity           = 'moderate'
        bolus_reduction_pct = 50
        basal_reduction_pct = 65
        carbs_per_hour_g    = 25
    elif avg_hr is not None:
        intensity           = 'light'
        bolus_reduction_pct = 25
        basal_reduction_pct = 50
        carbs_per_hour_g    = 15
    else:
        intensity           = 'unknown'
        bolus_reduction_pct = 50
        basal_reduction_pct = 65
        carbs_per_hour_g    = 20

    # Pre-walk BG: Riddell 2017 target 7–10 mmol/L for moderate aerobic.
    # E-01: Zaharieva 2020 Table 3 — closed-loop contraindication at > 15.0 mmol/L.
    prewalk_target_min, prewalk_target_max = 7.0, 10.0
    if bg_at_start is None:
        prewalk_assessment = None
    elif bg_at_start > 15.0:
        prewalk_assessment = 'contraindicated_cl'
    elif bg_at_start < prewalk_target_min:
        prewalk_assessment = 'low'
    elif bg_at_start <= prewalk_target_max:
        prewalk_assessment = 'optimal'
    else:
        prewalk_assessment = 'high'

    # Drop rate and forward hypo projection from walk-end BG at current rate
    slope = metrics.get('bg_slope_during_h')
    drop_flag = None
    projected_hypo_min = None
    if slope is not None:
        if slope < -2.0:
            drop_flag = 'rapid'
        elif slope < -0.5:
            drop_flag = 'elevated'
        else:
            drop_flag = 'normal'
        if slope < 0 and bg_at_end is not None and bg_at_end > 3.9:
            projected_hypo_min = round(((bg_at_end - 3.9) / abs(slope)) * 60.0)

    # Overnight risk from 2–12 h recovery data
    overnight_risk = 'low'
    for phase in recovery_phases:
        if phase['key'] in ('post_2_6h', 'post_6_12h'):
            if phase.get('hypos', 0) > 0:
                overnight_risk = 'confirmed'
                break
            s, m = phase.get('slope_per_hour'), phase.get('min_bg')
            if (s is not None and s < -1.5) or (m is not None and m < 4.5):
                overnight_risk = 'elevated'

    # Scott 2021 early-recovery carb trigger: BG < 8.0 mmol/L in 0–2 h post
    early = next((p for p in recovery_phases if p['key'] == 'post_0_2h'), {})
    early_carb_trigger = (
        early.get('min_bg') is not None
        and early['min_bg'] < 8.0
        and early.get('count', 0) > 0
    )

    duration_h    = metrics.get('duration_h') or 0.0
    total_carbs_g = round(duration_h * carbs_per_hour_g)

    return {
        'prewalk': {
            'bg_at_start':    bg_at_start,
            'target_range':   [prewalk_target_min, prewalk_target_max],
            'assessment':     prewalk_assessment,
            'iob_at_start':   iob_at_start,
            'iob_flag':       iob_flag,
        },
        'during': {
            'intensity':              intensity,
            'bg_at_end':              bg_at_end,
            'drop_rate_mmol_h':       slope,
            'drop_flag':              drop_flag,
            'projected_hypo_min':     projected_hypo_min,
            'first_30_drop_rate':     first_30_drop_rate,
            'first_30_flag':          first_30_flag,
            'rest_drop_rate':         rest_drop_rate,
            'ihe_burst_count':        ihe_burst_count,
            'post_exercise_hyper':    post_exercise_hyper,
        },
        'recovery': {
            'early_carb_trigger_met': early_carb_trigger,
            'overnight_risk':         overnight_risk,
            'risk_window_end_iso':    risk_window_end_iso,
        },
        'nextWalk': {
            'target_bg_range':            [prewalk_target_min, prewalk_target_max],
            'intensity':                  intensity,
            'basal_reduction_pct':        basal_reduction_pct,
            'basal_timing_min':           90,    # Riddell: start 90 min before
            'bolus_reduction_pct':        bolus_reduction_pct,
            'carbs_per_hour_g':           carbs_per_hour_g,
            'total_carbs_g':              total_carbs_g,
            'recovery_bolus_reduction_pct': 35,  # Scott 2021: 20–50%
            'recovery_basal_reduction_h': 9,     # Scott 2021: 6–12 h
            # 780G SmartGuard: raise CL temp target to 8.3 mmol/L (150 mg/dL),
            # start 90 min before activity, cancel when BG returns to normal range.
            # Zaharieva 2020 (doi:10.1016/j.jcjd.2020.06.003), Boom 2021 (doi:10.1111/jdi.13356)
            'cl_temp_target_mmol':        8.3,
            'cl_temp_target_mgdl':        150,
            'cl_temp_start_min_before':   90,
        },
    }


from pathlib import Path
from typing import Callable
from telemetry.walk_parsers import (
    FIT_EPOCH,
    _parse_carelink_csv,
    _parse_fit_records,
    _parse_gpx_track,
    _smartguard_summary,
)
from analytics.models.weather_routes import (
    _compute_route_fingerprint,
    _compute_route_series,
    _fetch_open_meteo_weather,
    _weather_effort_analytics,
    _weather_metrics,
)

BG_CONTEXT_WINDOW = timedelta(minutes=30)


def compute_stress_summary_for_walk_dir(
    walk_dir: Path,
    load_walk_meta_fn: Callable[[Path], dict],
) -> dict | None:
    fit_files = sorted(walk_dir.glob('*.fit'))
    if not fit_files:
        return None

    activity_points: list[dict] = []
    for fit_path in fit_files:
        parsed = _parse_fit_records(fit_path.read_bytes())
        activity_points.extend(parsed['points'])
    activity_points.sort(key=lambda p: p['timestamp'])
    if not activity_points:
        return None

    stress = _stress_decoupling_analytics(activity_points, [])
    summary = stress.get('summary') or {}
    if summary.get('score') is None:
        return None

    meta = load_walk_meta_fn(walk_dir)
    metrics = _summary_metrics(activity_points, [], [])
    return {
        'walk_id': meta.get('id'),
        'date': meta.get('date'),
        'name': meta.get('name') or meta.get('date') or meta.get('id'),
        'start_time': meta.get('start_time') or activity_points[0].get('timestamp_iso'),
        'score': summary.get('score'),
        'band': summary.get('band'),
        'elevated_minutes': summary.get('elevated_minutes'),
        'distance_km': metrics.get('distance_km'),
    }


def build_walk_analysis_payload(
    walk_dir: Path,
    walk_meta: dict,
    other_walk_dirs: list[Path],
    load_walk_meta_fn: Callable[[Path], dict],
) -> tuple[str, str | None, dict, dict, dict | None, dict | None]:
    date = walk_meta['date']
    walk_name = walk_meta['name']

    fit_files = sorted(walk_dir.glob('*.fit'))
    csv_files = sorted(walk_dir.glob('*.csv'))
    gpx_files = sorted(walk_dir.glob('*.gpx'))

    activity_points: list[dict] = []
    fit_track: list[list[float]] = []
    for fit_path in fit_files:
        parsed = _parse_fit_records(fit_path.read_bytes())
        activity_points.extend(parsed['points'])
        fit_track.extend(parsed['track'])

    activity_points.sort(key=lambda p: p['timestamp'])
    activity_series = []
    for p in activity_points:
        activity_series.append({
            'timestamp_iso': p['timestamp_iso'],
            'distance_km': p['distance_m'] / 1000.0 if p.get('distance_m') is not None else None,
            'hr': p.get('hr'),
            'altitude_m': p.get('altitude_m'),
        })

    if activity_points:
        start_dt = datetime.fromisoformat(activity_points[0]['timestamp_iso']) - BG_CONTEXT_WINDOW
        end_dt = datetime.fromisoformat(activity_points[-1]['timestamp_iso']) + BG_CONTEXT_WINDOW
        walk_start_ts = activity_points[0]['timestamp']
        walk_end_ts = activity_points[-1]['timestamp']
        walk_start_unix = datetime.fromisoformat(activity_points[0]['timestamp_iso']).timestamp()
        walk_end_unix = datetime.fromisoformat(activity_points[-1]['timestamp_iso']).timestamp()
    else:
        start_dt = None
        end_dt = None
        walk_start_ts = None
        walk_end_ts = None
        walk_start_unix = None
        walk_end_unix = None

    chart_distance_values = [
        p['distance_m'] / 1000.0 for p in activity_points if p.get('distance_m') is not None
    ]
    walk_distance_end = max(chart_distance_values) if chart_distance_values else None
    walk_duration_secs = (walk_end_ts - walk_start_ts) if walk_start_ts is not None and walk_end_ts is not None else None
    bg_buffer_secs = int(BG_CONTEXT_WINDOW.total_seconds())
    bg_buffer_km = (
        walk_distance_end * (bg_buffer_secs / walk_duration_secs)
        if walk_distance_end is not None and walk_duration_secs and walk_duration_secs > 0
        else 0.0
    )
    chart_distance_start = -bg_buffer_km if chart_distance_values else None
    chart_distance_end = (walk_distance_end + bg_buffer_km) if walk_distance_end is not None else None

    bg_points: list[dict] = []
    basal_points: list[dict] = []
    bolus_events: list[dict] = []
    smartguard_events: list[dict] = []
    for csv_path in csv_files:
        parsed = _parse_carelink_csv(csv_path)
        bg_points.extend(parsed['bg'])
        basal_points.extend(parsed['basal'])
        bolus_events.extend(parsed['bolus'])
        smartguard_events.extend(parsed.get('smartguard', []))

    bg_points.sort(key=lambda x: x['timestamp'])
    basal_points.sort(key=lambda x: x['timestamp'])
    bolus_events.sort(key=lambda x: x['timestamp'])
    smartguard_events.sort(key=lambda x: x['timestamp'])
    bolus_events_all = list(bolus_events)
    basal_points_all = list(basal_points)
    bg_points_all = list(bg_points)

    bg_points = _window_filter(bg_points, start_dt, end_dt, 'timestamp')
    basal_points = _window_filter(basal_points, start_dt, end_dt, 'timestamp')
    bolus_events = _window_filter(bolus_events, start_dt, end_dt, 'timestamp')
    smartguard_events = _window_filter(smartguard_events, start_dt, end_dt, 'timestamp')

    dist_pairs: list[tuple[float, float]] = [
        (datetime.fromisoformat(p['timestamp_iso']).timestamp(), p['distance_m'] / 1000.0)
        for p in activity_points if p.get('distance_m') is not None
    ]

    for pt in bg_points:
        point_ts = datetime.fromisoformat(pt['timestamp']).timestamp()
        if walk_start_unix is not None and point_ts < walk_start_unix:
            pt['distance_km'] = max(
                -bg_buffer_km,
                ((point_ts - walk_start_unix) / bg_buffer_secs) * bg_buffer_km,
            )
        elif walk_end_unix is not None and walk_distance_end is not None and point_ts > walk_end_unix:
            pt['distance_km'] = min(
                walk_distance_end + bg_buffer_km,
                walk_distance_end + ((point_ts - walk_end_unix) / bg_buffer_secs) * bg_buffer_km,
            )
        else:
            pt['distance_km'] = _ts_to_dist_km(point_ts, dist_pairs)

    def _ts_to_chart_dist(ts_secs: float) -> float | None:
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

    if dist_pairs and walk_start_unix is not None and walk_end_unix is not None and basal_points_all:
        chart_start_unix = walk_start_unix - bg_buffer_secs
        chart_end_unix = walk_end_unix + bg_buffer_secs

        basal_rows: list[tuple[float, float]] = []
        for point in basal_points_all:
            try:
                ts_secs = datetime.fromisoformat(point['timestamp']).timestamp()
                rate = float(point['rate'])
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
                'timestamp': datetime.fromtimestamp(chart_start_unix, tz=timezone.utc).isoformat(),
                'rate': carry_rate,
                'distance_km': chart_distance_start,
            })

        for ts_secs, rate in basal_rows:
            if ts_secs < chart_start_unix or ts_secs > chart_end_unix:
                continue
            dist = _ts_to_chart_dist(ts_secs)
            if dist is None:
                continue
            chart_basal.append({
                'timestamp': datetime.fromtimestamp(ts_secs, tz=timezone.utc).isoformat(),
                'rate': rate,
                'distance_km': dist,
            })

        if chart_basal:
            compressed: list[dict] = [chart_basal[0]]
            for point in chart_basal[1:]:
                prev = compressed[-1]
                if abs(float(point['rate']) - float(prev['rate'])) > 1e-9:
                    compressed.append(point)
            last_rate = compressed[-1]['rate']
            compressed.append({
                'timestamp': datetime.fromtimestamp(chart_end_unix, tz=timezone.utc).isoformat(),
                'rate': last_rate,
                'distance_km': chart_distance_end,
            })
            basal_points = compressed
        else:
            basal_points = []
    else:
        for pt in basal_points:
            pt['distance_km'] = _ts_to_dist_km(datetime.fromisoformat(pt['timestamp']).timestamp(), dist_pairs)

    for pt in bolus_events:
        pt['distance_km'] = _ts_to_dist_km(datetime.fromisoformat(pt['timestamp']).timestamp(), dist_pairs)

    for pt in smartguard_events:
        point_ts = datetime.fromisoformat(pt['timestamp']).timestamp()
        pt['distance_km'] = _ts_to_chart_dist(point_ts)

    time_markers: list[dict] = []
    map_hour_markers: list[dict] = []
    if activity_points and dist_pairs:
        start_ts = activity_points[0]['timestamp']
        end_ts = activity_points[-1]['timestamp']
        t = start_ts + 1800
        while t <= end_ts:
            elapsed_min = (t - start_ts) // 60
            dist = _ts_to_dist_km(
                (FIT_EPOCH + timedelta(seconds=t)).timestamp(), dist_pairs
            )
            if dist is not None:
                h, m = divmod(int(elapsed_min), 60)
                label = f'{h}h{m:02d}' if h else f'{int(elapsed_min)}min'
                time_markers.append({'distance_km': dist, 'label': label})
            t += 1800

        activity_points_with_coords = [
            point for point in activity_points
            if point.get('lat') is not None and point.get('lon') is not None
        ]
        t = start_ts + 3600
        while t <= end_ts and activity_points_with_coords:
            nearest_point = min(
                activity_points_with_coords,
                key=lambda point: abs(point['timestamp'] - t),
            )
            elapsed_hours = int((t - start_ts) // 3600)
            map_hour_markers.append({
                'lat': nearest_point['lat'],
                'lon': nearest_point['lon'],
                'label': f'{elapsed_hours}h',
            })
            t += 3600

    bg_pairs_for_map: list[tuple[float, float]] = []
    for point in bg_points:
        try:
            ts_unix = datetime.fromisoformat(point['timestamp']).timestamp()
            bg_val = float(point['bg'])
        except (KeyError, TypeError, ValueError):
            continue
        bg_pairs_for_map.append((ts_unix, bg_val))
    bg_pairs_for_map.sort(key=lambda x: x[0])

    map_track: list[list[float | None]] = []
    for point in activity_points:
        if point.get('lat') is None or point.get('lon') is None:
            continue
        try:
            point_ts = datetime.fromisoformat(point['timestamp_iso']).timestamp()
        except (KeyError, ValueError):
            point_ts = None
        bg_val = _interp_bg(point_ts, bg_pairs_for_map) if point_ts is not None and bg_pairs_for_map else None
        map_track.append([
            point['lat'],
            point['lon'],
            point.get('hr'),
            bg_val,
        ])

    if not map_track:
        if fit_track:
            map_track = fit_track
        elif gpx_files:
            map_track = _parse_gpx_track(gpx_files[0])
        else:
            map_track = []

    weather_points: list[dict] = []
    if activity_points and dist_pairs:
        if map_track:
            weather_lat = map_track[0][0]
            weather_lon = map_track[0][1]
        else:
            coord_points = [p for p in activity_points if p.get('lat') is not None and p.get('lon') is not None]
            weather_lat = coord_points[0]['lat'] if coord_points else None
            weather_lon = coord_points[0]['lon'] if coord_points else None

        if weather_lat is not None and weather_lon is not None:
            activity_start_dt = datetime.fromisoformat(activity_points[0]['timestamp_iso'])
            activity_end_dt = datetime.fromisoformat(activity_points[-1]['timestamp_iso'])
            weather_rows = _fetch_open_meteo_weather(weather_lat, weather_lon, activity_start_dt, activity_end_dt)
            for row in weather_rows:
                try:
                    ts = datetime.fromisoformat(row['timestamp'])
                    if ts.tzinfo is None:
                        ts = ts.replace(tzinfo=timezone.utc)
                except (KeyError, ValueError):
                    continue
                distance_km = _ts_to_dist_km(ts.timestamp(), dist_pairs)
                if distance_km is None:
                    continue
                weather_points.append({
                    'timestamp': row['timestamp'],
                    'distance_km': distance_km,
                    'temp_c': row.get('temp_c'),
                    'apparent_c': row.get('apparent_c'),
                    'wind_kph': row.get('wind_kph'),
                    'wind_dir_deg': row.get('wind_dir_deg'),
                })

    metrics = _summary_metrics(activity_points, bg_points, bolus_events)
    sensor_gaps = _sensor_gap_detection(activity_points, bg_points_all)
    recovery_phases = _extended_recovery_phases(activity_points, bg_points_all)
    risk_profile = _exercise_risk_profile(activity_points, bg_points_all, metrics, recovery_phases, bolus_events_all)
    smartguard_summary = _smartguard_summary(activity_points, smartguard_events)
    weather_effort = _weather_effort_analytics(activity_points, weather_points, metrics.get('duration_h'))
    stress_analytics = _stress_decoupling_analytics(activity_points, weather_points)
    insulin_stress_effect = _insulin_stress_effect_analytics(activity_points, bolus_events_all, weather_points)

    trend_rows: list[dict] = []
    current_summary = stress_analytics.get('summary') or {}
    if current_summary.get('score') is not None:
        trend_rows.append({
            'walk_id': walk_meta.get('id'),
            'date': walk_meta.get('date'),
            'name': walk_name or walk_meta.get('date') or walk_meta.get('id'),
            'start_time': walk_meta.get('start_time') or (activity_points[0]['timestamp_iso'] if activity_points else None),
            'score': current_summary.get('score'),
            'band': current_summary.get('band'),
            'elevated_minutes': current_summary.get('elevated_minutes'),
            'distance_km': metrics.get('distance_km'),
        })

    for other_walk_dir in other_walk_dirs:
        if other_walk_dir == walk_dir:
            continue
        other_summary = compute_stress_summary_for_walk_dir(other_walk_dir, load_walk_meta_fn)
        if other_summary is not None:
            trend_rows.append(other_summary)

    trend_rows.sort(key=lambda r: (r.get('start_time') or '', r.get('date') or '', r.get('walk_id') or ''))

    payload = {
        'activity': activity_series,
        'bg': bg_points,
        'basal': basal_points,
        'bolus': bolus_events,
        'phaseAnalytics': _phase_glucose_analytics(activity_points, bg_points),
        'intensityAnalytics': _intensity_glucose_analytics(activity_points, bg_points),
        'sensorGaps': sensor_gaps,
        'recoveryPhases': recovery_phases,
        'riskProfile': risk_profile,
        'smartguard': {
            'events': smartguard_events,
            'summary': smartguard_summary,
        },
        'weather': weather_points,
        'windProfile': weather_effort['wind_profile'],
        'windRose': weather_effort['wind_rose'],
        'stressAnalytics': stress_analytics,
        'insulinStressEffect': insulin_stress_effect,
        'stressTrend': trend_rows,
        'mapTrack': map_track,
        'mapHourMarkers': map_hour_markers,
        'timeMarkers': time_markers,
        'walkDistanceStart': 0.0 if chart_distance_values else None,
        'walkDistanceEnd': walk_distance_end,
        'chartDistanceStart': chart_distance_start,
        'chartDistanceEnd': chart_distance_end,
    }
    metrics['bg_slope_during_h'] = payload['phaseAnalytics'].get('during_slope_per_hour')
    metrics.update(_weather_metrics(weather_points))
    metrics.update({
        'headwind_exposure_pct': weather_effort.get('headwind_exposure_pct'),
        'headwind_avg_kph': weather_effort.get('headwind_avg_kph'),
        'tailwind_avg_kph': weather_effort.get('tailwind_avg_kph'),
        'weather_stress_score': weather_effort.get('weather_stress_score'),
        'weather_stress_band': weather_effort.get('weather_stress_band'),
        'hr_decoupling_score': stress_analytics['summary'].get('score'),
        'hr_decoupling_band': stress_analytics['summary'].get('band'),
        'hr_elevated_minutes': stress_analytics['summary'].get('elevated_minutes'),
        'insulin_stress_multiplier': insulin_stress_effect['summary'].get('stress_multiplier'),
        'insulin_stress_band': insulin_stress_effect['summary'].get('band'),
        'insulin_iob_overlap_minutes': insulin_stress_effect['summary'].get('overlap_minutes'),
        'insulin_iob_weighted_overlap_minutes': insulin_stress_effect['summary'].get('weighted_overlap_minutes'),
        'smartguard_event_count': smartguard_summary.get('event_count'),
        'smartguard_predicted_low_suspend_count': smartguard_summary.get('predicted_low_suspend_count'),
        'smartguard_suspend_count': smartguard_summary.get('suspend_count'),
        'smartguard_resume_count': smartguard_summary.get('resume_count'),
        'smartguard_active': smartguard_summary.get('any_activity'),
    })

    route_fingerprint = _compute_route_fingerprint(map_track, metrics.get("distance_km"))
    route_series = (
        _compute_route_series(activity_points, bg_points, weather_points, metrics["distance_km"])
        if route_fingerprint and metrics.get("distance_km")
        else None
    )

    return date, walk_name, payload, metrics, route_fingerprint, route_series
