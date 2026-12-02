"""Multi-sport activity taxonomy, FIT/Garmin normalizers, indoor detection, and modality classification."""

from __future__ import annotations

import math

CANONICAL_SPORT_TYPES: tuple[str, ...] = (
    "walking",
    "hiking",
    "running",
    "cycling",
    "strength_training",
    "hiit",
    "swimming",
    "rowing",
    "yoga",
    "cardio",
    "winter_sports",
    "other",
)

CANONICAL_MODALITIES: tuple[str, ...] = (
    "aerobic",
    "interval",
    "resistance",
    "mixed",
)

# FIT SDK Profile sport enum (mesg 18 field 5 / mesg 12 field 0)
FIT_SPORT_MAP: dict[int, str] = {
    0: "other",              # generic
    1: "running",            # running
    2: "cycling",            # cycling
    3: "other",              # transition
    4: "cardio",             # fitness_equipment
    5: "swimming",           # swimming
    6: "hiit",               # basketball (intermittent court)
    7: "hiit",               # soccer (intermittent field)
    8: "hiit",               # tennis
    9: "hiit",               # american_football
    10: "strength_training", # training (refined via sub_sport below)
    11: "walking",           # walking
    12: "winter_sports",     # cross_country_skiing
    13: "winter_sports",     # alpine_skiing
    14: "winter_sports",     # snowboarding
    15: "rowing",            # rowing
    16: "hiking",            # mountaineering
    17: "hiking",            # hiking
    18: "other",             # multisport
    19: "rowing",            # paddling
    25: "winter_sports",     # snowshoeing
    26: "strength_training", # rock_climbing / bouldering
    29: "cardio",            # floor_climbing
    31: "strength_training", # rock_climbing
    37: "rowing",            # stand_up_paddleboarding
    41: "rowing",            # kayaking
    43: "yoga",              # yoga (newer SDK profiles)
    44: "yoga",              # pilates
    62: "hiit",              # hiit
    65: "cycling",           # indoor_cycling (some Garmin profiles)
}

# FIT SDK Profile sub_sport enum (mesg 18 field 6 / mesg 12 field 1)
FIT_SUB_SPORT_MAP: dict[int, str] = {
    0: "generic",
    1: "treadmill",
    2: "street",
    3: "trail",
    4: "track",
    5: "spin",
    6: "indoor_cycling",
    7: "road",
    8: "mountain",
    9: "downhill",
    10: "recumbent",
    11: "cyclocross",
    12: "hand_cycling",
    13: "track_cycling",
    14: "indoor_rowing",
    15: "elliptical",
    16: "stair_climbing",
    17: "lap_swimming",
    18: "open_water_swimming",
    19: "flexibility_training",
    20: "strength_training",
    21: "warm_up",
    22: "match",
    23: "exercise",
    24: "challenge",
    25: "indoor_skiing",
    26: "cardio_training",
    27: "indoor_walking",
    28: "e_bike_fitness",
    29: "bmx",
    30: "casual_walking",
    31: "speed_walking",
    43: "yoga",
    44: "pilates",
    45: "indoor_running",
    46: "gravel_cycling",
    58: "virtual_activity",
    62: "hiit",
}

# Sub-sports that override parent FIT sport (e.g., sport=training(10) or fitness_equipment(4))
SUB_SPORT_TO_SPORT_OVERRIDE: dict[str, str] = {
    "treadmill": "running",
    "indoor_running": "running",
    "indoor_cycling": "cycling",
    "spin": "cycling",
    "gravel_cycling": "cycling",
    "track_cycling": "cycling",
    "indoor_rowing": "rowing",
    "indoor_walking": "walking",
    "casual_walking": "walking",
    "speed_walking": "walking",
    "lap_swimming": "swimming",
    "open_water_swimming": "swimming",
    "strength_training": "strength_training",
    "cardio_training": "cardio",
    "elliptical": "cardio",
    "stair_climbing": "cardio",
    "yoga": "yoga",
    "pilates": "yoga",
    "flexibility_training": "yoga",
    "hiit": "hiit",
}

INDOOR_SUB_SPORTS: frozenset[str] = frozenset({
    "treadmill",
    "indoor_running",
    "indoor_cycling",
    "spin",
    "indoor_rowing",
    "indoor_walking",
    "indoor_cardio",
    "indoor_skiing",
    "elliptical",
    "stair_climbing",
    "lap_swimming",
    "strength_training",
    "cardio_training",
    "flexibility_training",
    "yoga",
    "pilates",
    "virtual_activity",
    "hiit",
})

# Garmin Connect activityType.typeKey -> (sport_type, sub_sport)
GARMIN_TYPEKEY_MAP: dict[str, tuple[str, str | None]] = {
    "walking": ("walking", None),
    "casual_walking": ("walking", "casual_walking"),
    "speed_walking": ("walking", "speed_walking"),
    "treadmill_walking": ("walking", "indoor_walking"),
    "indoor_walking": ("walking", "indoor_walking"),
    "hiking": ("hiking", None),
    "mountaineering": ("hiking", "mountaineering"),
    "running": ("running", None),
    "street_running": ("running", "street"),
    "trail_running": ("running", "trail"),
    "track_running": ("running", "track"),
    "treadmill_running": ("running", "treadmill"),
    "indoor_running": ("running", "indoor_running"),
    "ultra_run": ("running", "trail"),
    "cycling": ("cycling", None),
    "road_biking": ("cycling", "road"),
    "mountain_biking": ("cycling", "mountain"),
    "gravel_cycling": ("cycling", "gravel_cycling"),
    "cyclocross": ("cycling", "cyclocross"),
    "indoor_cycling": ("cycling", "indoor_cycling"),
    "virtual_ride": ("cycling", "virtual_activity"),
    "spin": ("cycling", "spin"),
    "track_cycling": ("cycling", "track_cycling"),
    "e_bike_fitness": ("cycling", "e_bike_fitness"),
    "strength_training": ("strength_training", "strength_training"),
    "weight_training": ("strength_training", "strength_training"),
    "functional_strength": ("strength_training", "strength_training"),
    "calisthenics": ("strength_training", "strength_training"),
    "bouldering": ("strength_training", "bouldering"),
    "rock_climbing": ("strength_training", "rock_climbing"),
    "indoor_climbing": ("strength_training", "strength_training"),
    "hiit": ("hiit", "hiit"),
    "interval_training": ("hiit", "hiit"),
    "crossfit": ("hiit", "hiit"),
    "tabata": ("hiit", "hiit"),
    "tennis": ("hiit", "tennis"),
    "squash": ("hiit", "squash"),
    "basketball": ("hiit", "basketball"),
    "soccer": ("hiit", "soccer"),
    "football": ("hiit", "football"),
    "swimming": ("swimming", None),
    "lap_swimming": ("swimming", "lap_swimming"),
    "open_water_swimming": ("swimming", "open_water_swimming"),
    "rowing": ("rowing", None),
    "indoor_rowing": ("rowing", "indoor_rowing"),
    "kayaking": ("rowing", "kayaking"),
    "stand_up_paddleboarding": ("rowing", "stand_up_paddleboarding"),
    "yoga": ("yoga", "yoga"),
    "pilates": ("yoga", "pilates"),
    "breathwork": ("yoga", "flexibility_training"),
    "cardio": ("cardio", "cardio_training"),
    "cardio_training": ("cardio", "cardio_training"),
    "indoor_cardio": ("cardio", "indoor_cardio"),
    "elliptical": ("cardio", "elliptical"),
    "stair_climbing": ("cardio", "stair_climbing"),
    "floor_climbing": ("cardio", "stair_climbing"),
    "fitness_equipment": ("cardio", "cardio_training"),
    "cross_country_skiing": ("winter_sports", "cross_country_skiing"),
    "skate_skiing": ("winter_sports", "cross_country_skiing"),
    "resort_skiing": ("winter_sports", "alpine_skiing"),
    "alpine_skiing": ("winter_sports", "alpine_skiing"),
    "snowboarding": ("winter_sports", "snowboarding"),
    "snowshoeing": ("winter_sports", "snowshoeing"),
    "multisport": ("other", "multisport"),
    "other": ("other", None),
}

AEROBIC_SPORTS: frozenset[str] = frozenset({
    "walking",
    "hiking",
    "running",
    "cycling",
    "swimming",
    "rowing",
    "cardio",
})

INTERVAL_SPORTS: frozenset[str] = frozenset({"hiit"})
RESISTANCE_SPORTS: frozenset[str] = frozenset({"strength_training"})
MIXED_SPORTS: frozenset[str] = frozenset({"yoga", "other"})

# Non-exercise / malformed Garmin activity types to ignore during sync
UNSUPPORTED_GARMIN_TYPEKEYS: frozenset[str] = frozenset({
    "sleep",
    "nap",
    "sedentary",
    "driving",
    "uncategorized_non_exercise",
})


def normalize_fit_sport(
    fit_sport_id: int | None,
    fit_sub_sport_id: int | None = None,
) -> tuple[str, str | None]:
    """Map FIT SDK sport/sub_sport integer enums to (canonical sport_type, sub_sport)."""
    sub_sport = FIT_SUB_SPORT_MAP.get(int(fit_sub_sport_id)) if fit_sub_sport_id is not None else None
    if sub_sport == "generic":
        sub_sport = None

    if sub_sport and sub_sport in SUB_SPORT_TO_SPORT_OVERRIDE:
        sport_type = SUB_SPORT_TO_SPORT_OVERRIDE[sub_sport]
    elif fit_sport_id is not None:
        sport_type = FIT_SPORT_MAP.get(int(fit_sport_id), "other")
    else:
        sport_type = "other"

    if sport_type not in CANONICAL_SPORT_TYPES:
        sport_type = "other"
    return sport_type, sub_sport


def normalize_garmin_type_key(type_key: str | None) -> tuple[str, str | None]:
    """Normalize a Garmin Connect activityType.typeKey string into (sport_type, sub_sport)."""
    if not type_key:
        return "other", None
    cleaned = str(type_key).strip().lower().replace("-", "_").replace(" ", "_")
    if cleaned in GARMIN_TYPEKEY_MAP:
        return GARMIN_TYPEKEY_MAP[cleaned]

    # Substring fallback heuristics for unseen Garmin model variants
    if "walk" in cleaned:
        return "walking", "indoor_walking" if "indoor" in cleaned or "treadmill" in cleaned else None
    if "hik" in cleaned or "mountaineer" in cleaned:
        return "hiking", None
    if "run" in cleaned or "jog" in cleaned:
        return "running", "treadmill" if "treadmill" in cleaned or "indoor" in cleaned else None
    if "cycl" in cleaned or "bik" in cleaned or "spin" in cleaned or "ride" in cleaned:
        return "cycling", "indoor_cycling" if "indoor" in cleaned or "virtual" in cleaned or "spin" in cleaned else None
    if "strength" in cleaned or "weight" in cleaned or "climb" in cleaned or "boulder" in cleaned:
        return "strength_training", "strength_training"
    if "hiit" in cleaned or "interval" in cleaned or "crossfit" in cleaned or "tabata" in cleaned:
        return "hiit", "hiit"
    if "swim" in cleaned:
        return "swimming", "lap_swimming" if "lap" in cleaned or "pool" in cleaned else None
    if "row" in cleaned or "kayak" in cleaned or "paddle" in cleaned:
        return "rowing", "indoor_rowing" if "indoor" in cleaned else None
    if "yoga" in cleaned or "pilates" in cleaned or "stretch" in cleaned:
        return "yoga", "yoga"
    if "cardio" in cleaned or "elliptical" in cleaned or "stair" in cleaned:
        return "cardio", "cardio_training"
    if "ski" in cleaned or "snow" in cleaned:
        return "winter_sports", cleaned
    return "other", cleaned or None


def is_supported_garmin_activity(act: dict | None) -> bool:
    """Return True for any valid recorded Garmin exercise activity (not restricted to walking/hiking)."""
    if not isinstance(act, dict):
        return False
    activity_id = act.get("activityId")
    if activity_id is None or str(activity_id).strip() == "":
        return False
    act_type = act.get("activityType")
    if isinstance(act_type, dict):
        act_type = act_type.get("typeKey")
    if act_type and str(act_type).strip().lower() in UNSUPPORTED_GARMIN_TYPEKEYS:
        return False
    return True


def detect_is_indoor(
    sport_type: str | None,
    sub_sport: str | None = None,
    track: list | None = None,
    distance_m: float | None = None,
) -> bool:
    """Determine whether an activity is indoor / non-GPS."""
    if sub_sport and str(sub_sport).lower() in INDOOR_SUB_SPORTS:
        return True
    if track is not None and len(track) == 0:
        return True
    if track is None and (distance_m is None or distance_m <= 0):
        if sport_type in ("strength_training", "hiit", "yoga", "cardio"):
            return True
    return False


def _count_ihe_bursts_simple(activity_points: list[dict], max_hr_ref: float = 175.0) -> int:
    """Count distinct >=85% HRmax bursts lasting >=10s separated by recovery drops (<80% HRmax)."""
    if not activity_points or max_hr_ref <= 0:
        return 0
    high_thresh = 0.85 * max_hr_ref
    recovery_thresh = 0.80 * max_hr_ref
    pts = sorted(
        (p for p in activity_points if p.get("timestamp") is not None),
        key=lambda p: float(p["timestamp"]),
    )
    burst_count = 0
    in_burst = False
    recovered = True
    burst_start_ts: float | None = None
    for p in pts:
        hr = p.get("hr")
        if hr is None:
            if in_burst:
                in_burst = False
                burst_start_ts = None
            continue
        ts = float(p["timestamp"])
        hr_f = float(hr)
        if hr_f >= high_thresh:
            if not in_burst and recovered:
                in_burst = True
                burst_start_ts = ts
        else:
            if in_burst and burst_start_ts is not None:
                if ts - burst_start_ts >= 10.0:
                    burst_count += 1
                    recovered = False
                in_burst = False
                burst_start_ts = None
            if hr_f < recovery_thresh:
                recovered = True
    if in_burst and burst_start_ts is not None and pts:
        if float(pts[-1]["timestamp"]) - burst_start_ts >= 10.0:
            burst_count += 1
    return burst_count


def _has_interval_lap_signature(laps: list[dict] | None, activity_points: list[dict] | None) -> bool:
    """Detect structured interval training from FIT lap intensities or high HR variability across laps."""
    if not laps or len(laps) < 3:
        return False
    interval_or_rest_laps = sum(1 for lap in laps if lap.get("intensity") in (1, 5))
    if interval_or_rest_laps >= 2:
        return True
    lap_hrs = [float(lap["avg_hr"]) for lap in laps if lap.get("avg_hr") is not None and float(lap["avg_hr"]) > 0]
    if len(lap_hrs) >= 3:
        mean_hr = sum(lap_hrs) / len(lap_hrs)
        if mean_hr > 0:
            std_hr = math.sqrt(sum((v - mean_hr) ** 2 for v in lap_hrs) / len(lap_hrs))
            if (std_hr / mean_hr) >= 0.12:
                return True
    return False


def classify_modality(
    sport_type: str | None,
    sub_sport: str | None = None,
    activity_points: list[dict] | None = None,
    laps: list[dict] | None = None,
    max_hr_ref: float = 175.0,
) -> str:
    """Classify an activity into canonical physiological modality: aerobic | interval | resistance | mixed."""
    sport = (sport_type or "other").strip().lower()
    sub = (sub_sport or "").strip().lower()

    if sport in RESISTANCE_SPORTS or sub == "strength_training":
        return "resistance"
    if sport in INTERVAL_SPORTS or sub == "hiit":
        return "interval"
    if sport == "winter_sports":
        if sub in ("cross_country_skiing", "snowshoeing"):
            base = "aerobic"
        else:
            return "mixed"
    elif sport in AEROBIC_SPORTS:
        base = "aerobic"
    else:
        return "mixed"

    # Telemetry promotion rule (Parent et al. 2024): continuous endurance promoted to interval
    # if >=3 distinct IHE bursts (>=85% HRmax, >=10s) or structured interval laps are present.
    if activity_points and _count_ihe_bursts_simple(activity_points, max_hr_ref=max_hr_ref) >= 3:
        return "interval"
    if _has_interval_lap_signature(laps, activity_points):
        return "interval"
    return base


def cadence_unit_for_sport(sport_type: str | None) -> str | None:
    sport = (sport_type or "").strip().lower()
    if sport in ("walking", "hiking", "running", "rowing"):
        return "spm"
    if sport == "cycling":
        return "rpm"
    return None
