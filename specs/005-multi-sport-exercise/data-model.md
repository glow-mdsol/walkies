# Data Model: Multi-Sport Exercise Telemetry, Indoor Workouts & Personalized Intensity Zones

**Feature**: `005-multi-sport-exercise`  
**Date**: 2026-11-29  
**Spec**: [spec.md](./spec.md) | **Research**: [research.md](./research.md)

All persisted glucose values remain in canonical **`mmol/L`** (`1 mmol/L = 18.0182 mg/dL`) and all timestamps remain UTC ISO-8601 (`...Z` / `+00:00`). Existing SQLite/PostgreSQL table names (`walk_analytics`, `walk_sources`, `share_links`, `user_settings`, `activity_epochs`) and on-disk directories (`{DATA_DIR}/{user_sub}/{YYYY-MM-DD}/{activity_id}/`) are retained with idempotent additive migrations to guarantee 100% backward compatibility.

---

## 1. Entity: Activity Metadata (`meta.json`)

Stored per activity in `{DATA_DIR}/{user_sub}/{YYYY-MM-DD}/{activity_id}/meta.json` and loaded via `_load_walk_meta` (aliased `_load_activity_meta`).

| Field | Type | Default (Legacy Read Fallback) | Description |
| :--- | :--- | :--- | :--- |
| `id` | `string` (UUID) | Directory name | Canonical activity UUID (unchanged for legacy walks) |
| `legacy_id` | `string \| null` | `null` | Legacy slug if migrated from pre-UUID format |
| `date` | `string` (`YYYY-MM-DD`) | Parent folder name | Local calendar date of activity |
| `name` | `string` | `""` | User-visible activity title (e.g., `"Morning Tempo Run"`, `"Upper Body Strength"`) |
| `start_time` | `string \| null` (ISO-8601 UTC) | `null` | Start timestamp from FIT/Garmin |
| `end_time` | `string \| null` (ISO-8601 UTC) | `null` | End timestamp from FIT/Garmin (used for paired-session gap detection) |
| `rating` | `integer` (`1–5`) | `3` | User activity rating |
| `sport_type` | `string` | **`"walking"`** | Normalized canonical sport identifier (see enum below) |
| `sub_sport` | `string \| null` | `null` | Normalized sub-sport (e.g., `treadmill`, `trail`, `indoor_cycling`, `lap_swimming`) |
| `modality` | `string` | **`"aerobic"`** | Effective physiological modality: `aerobic` \| `interval` \| `resistance` \| `mixed` |
| `modality_auto` | `string` | **`"aerobic"`** | Auto-classified modality computed from FIT/Garmin metadata + HR/lap telemetry |
| `modality_override` | `string \| null` | `null` | Optional user override (`aerobic` \| `interval` \| `resistance` \| `mixed`); when non-null, supersedes `modality_auto` |
| `modality_source` | `string` | `"default"` | Provenance: `"override"` \| `"auto"` \| `"default"` |
| `is_indoor` | `boolean` | **`false`** | `true` when sub-sport is indoor OR GPS track is empty |
| `fit_identity` | `string \| null` | `null` | Stable FIT `file_id` fingerprint for deduplication |
| `garmin_activity_id` | `string \| null` | `null` | Garmin Connect upstream activity ID |
| `cgm_source` | `string \| null` | `null` | `"database"` \| `null` |
| `carelink_reused_from` | `string \| null` | `null` | Source activity UUID if CSV reused |
| `carelink_start_time` | `string \| null` | `null` | Aligned CGM window start |
| `carelink_end_time` | `string \| null` | `null` | Aligned CGM window end |

### Canonical `sport_type` Taxonomy
- `walking`, `hiking`, `running`, `cycling`, `strength_training`, `hiit`, `swimming`, `rowing`, `yoga`, `cardio`, `winter_sports`, `other`.
- Unrecognized FIT sport enums or Garmin `activityType.typeKey` values map cleanly to `sport_type = "other"`, `modality = "mixed"`.

### Modality State Transitions
1. **Ingested (FIT upload or Garmin sync)**: `modality_auto = classify_modality(...)`, `modality_override = None`, `modality = modality_auto`, `modality_source = "auto"`.
2. **Legacy Record Loaded (missing `sport_type`)**: `sport_type = "walking"`, `modality = "aerobic"`, `modality_auto = "aerobic"`, `modality_override = None`, `modality_source = "default"`, `is_indoor = False`.
3. **User Override (`POST /api/activities/{id}/modality`)**:
   - Passing a valid modality (`aerobic`, `interval`, `resistance`, `mixed`): sets `modality_override = <value>`, `modality = <value>`, `modality_source = "override"`.
   - Passing `null` / `"auto"`: clears `modality_override = None`, restores `modality = modality_auto`, `modality_source = "auto"`.
   - Writing `meta.json` updates its SHA-256 content hash, automatically triggering cache invalidation and deterministic analytics recomputation.

---

## 2. Database Schema Changes (`backend/analytics/db.py`)

### 2.1 `ANALYTICS_VERSION`
- Increment from `"2026-10-22-v3"` to **`"2026-11-29-v4"`** so all existing cached `walk_analytics` and `daily_analytics` rows recompute cleanly on next read with personalized `%HRR`, multi-sport metadata, and paired-session context.

### 2.2 `walk_analytics` Table (Idempotent Additive Columns)
Retain existing columns (`walk_id`, `walk_date`, `walk_name`, `start_time`, `source_hash`, `analytics_version`, `computed_at`, `distance_km`, `duration_h`, `avg_hr`, `bg_delta`, `tir_pct`, `bolus_units`, `weather_stress_score`, `hr_decoupling_score`, `metrics_json`, `summary_json`, `route_fingerprint_json`, `route_series_json`, `rating`) and add:

| Column | SQL Type | Default | Purpose |
| :--- | :--- | :--- | :--- |
| `sport_type` | `TEXT` | `'walking'` | Indexed sport label for fast library filtering (`FR-010`) |
| `sub_sport` | `TEXT` | `NULL` | Normalized sub-sport (e.g., `indoor_cycling`, `treadmill`) |
| `modality` | `TEXT` | `'aerobic'` | Effective modality (`aerobic`, `interval`, `resistance`, `mixed`) |
| `is_indoor` | `INTEGER` | `0` | `1` for indoor/non-GPS sessions, `0` for outdoor GPS sessions |

**Index**:
```sql
CREATE INDEX IF NOT EXISTS idx_walk_analytics_sport_modality
    ON walk_analytics(sport_type, modality, start_time DESC);
```

### 2.3 `user_settings` Table (Idempotent Additive Columns)
Retain all existing clinical, sync, and RBAC columns and add:

| Column | SQL Type | Default | Validation Bounds | Purpose |
| :--- | :--- | :--- | :--- | :--- |
| `age` | `INTEGER` | `NULL` | `5 <= age <= 110` | Optional user age for Tanaka `208 - 0.7 * age` `HRmax` fallback |
| `max_hr` | `INTEGER` | `NULL` | `100 <= max_hr <= 230` | Optional observed maximum heart rate (bpm); takes precedence over `age` |
| `resting_hr` | `INTEGER` | `NULL` | `30 <= resting_hr <= 120` | Optional manual resting HR override (bpm); takes precedence over `daily_wellness_summaries.resting_hr` |
| `weight_kg` | `REAL` | `NULL` | `15.0 <= weight_kg <= 300.0` | Optional body weight (kg) for Scott 2021 `0.4 g/kg` bedtime & `1.0–1.2 g/kg/h` recovery carb calculations |

**Cross-Field Validation Rules (enforced on `POST /api/user/settings` and `upsert_user_settings`)**:
- Reject non-numeric or out-of-range values with HTTP `422` (or `400` in manual validation) and descriptive detail message.
- Let `effective_max_hr = max_hr if max_hr is not None else (round(208 - 0.7 * age) if age is not None else 175)`.
- If `resting_hr is not None` and `effective_max_hr - resting_hr < 20`: reject with HTTP `400`/`422` (`"resting_hr must be at least 20 bpm below max_hr"`).
- Clearing a field by passing `null` or `""` stores `NULL` cleanly (re-enabling automatic fallback).

---

## 3. Derived Analytics Entities (In-Payload Structures)

### 3.1 `hrBasis` (Personalized Heart Rate Reserve Provenance)
```json
{
  "method": "karvonen_hrr",
  "hr_max": 182,
  "hr_max_source": "user_max_hr",
  "hr_rest": 54,
  "hr_rest_source": "wellness_sync",
  "hr_reserve": 128,
  "thresholds_bpm": {
    "light_max": 105,
    "moderate_min": 105,
    "moderate_max": 131,
    "vigorous_min": 131,
    "ihe_burst_min": 155
  }
}
```
- `hr_max_source`: `"user_max_hr"` | `"age_tanaka"` | `"default_fallback"`
- `hr_rest_source`: `"user_resting_hr"` | `"wellness_sync"` | `"default_fallback"`
- `light_max = round(hr_rest + 0.40 * hr_reserve)`, `vigorous_min = round(hr_rest + 0.60 * hr_reserve)`, `ihe_burst_min = round(0.85 * hr_max)`.

### 3.2 `intensityAnalytics` (Updated `%HRR` Zone Row)
```json
[
  {
    "zone": "Light",
    "label": "Light (<40% HRR)",
    "hrr_range": "<40%",
    "bpm_range": "<105 bpm",
    "minutes": 14.5,
    "pct_time": 32.2,
    "samples": 870,
    "bg_std": 0.42,
    "bg_slope_per_hour": -0.8
  },
  {
    "zone": "Moderate",
    "label": "Moderate (40–59% HRR)",
    "hrr_range": "40–59%",
    "bpm_range": "105–130 bpm",
    "minutes": 21.0,
    "pct_time": 46.7,
    "samples": 1260,
    "bg_std": 0.55,
    "bg_slope_per_hour": -1.6
  },
  {
    "zone": "Vigorous",
    "label": "Vigorous (>=60% HRR)",
    "hrr_range": ">=60%",
    "bpm_range": ">=131 bpm",
    "minutes": 9.5,
    "pct_time": 21.1,
    "samples": 570,
    "bg_std": 0.61,
    "bg_slope_per_hour": -0.9
  }
]
```
- When an activity has no HR telemetry (`Edge Case: Missing Heart Rate Telemetry`), `intensityAnalytics` is `[]` and `hrAvailable: false` is included on the payload so the UI renders a clear notice without crashing.

### 3.3 `telemetrySummary` (Sport-Relevant Power, Cadence, Pace, Laps)
```json
{
  "avg_pace_min_km": 5.32,
  "avg_speed_kph": 11.28,
  "avg_power_w": 215.0,
  "max_power_w": 410.0,
  "avg_cadence": 86.0,
  "max_cadence": 102.0,
  "cadence_unit": "rpm",
  "lap_count": 6,
  "total_calories": 485
}
```
- `cadence_unit`: `"spm"` for running/walking/hiking, `"rpm"` for cycling/rowing, `null` when cadence absent.

### 3.4 `pairedSessions` (Back-to-Back Sequence Entity)
```json
[
  {
    "first_activity_id": "uuid-1",
    "second_activity_id": "uuid-2",
    "first_name": "Gym Strength",
    "second_name": "Treadmill Run",
    "first_sport_type": "strength_training",
    "second_sport_type": "running",
    "first_modality": "resistance",
    "second_modality": "aerobic",
    "gap_minutes": 12.5,
    "order_pattern": "resistance_before_aerobic",
    "clinical_note": "Resistance preceded aerobic work by 12.5 min. Clinical evidence (Yardley et al., 2012) indicates resistance-first ordering can attenuate acute glucose drops during subsequent aerobic exercise, though delayed post-exercise sensitivity still warrants monitoring.",
    "combined_bg_delta_mmol": -0.9
  }
]
```
- Detection window: `-5.0 <= gap_minutes <= 60.0` between consecutive activities for the same `user_sub` on the same `date`.

---

## 4. Cache Fingerprinting & Invalidation Rules

1. **Activity Cache Key (`walk_source_hash`)**:
   - SHA-256 over all files in `{activity_dir}` (including `meta.json`, `.fit`, `.csv`, `.gpx`) **plus** an optional `context_fingerprint` dict containing:
     - `ANALYTICS_VERSION`
     - Physiological & clinical settings: `age`, `max_hr`, `resting_hr`, `weight_kg`, `user_type`, `target_low_mmol`, `target_high_mmol`, `hypo_threshold_mmol`, `hyper_threshold_mmol`, `wellness_resting_hr`
     - Same-day sibling activity tuples `(id, start_time, end_time, modality)` for paired-session consistency
   - Changing any physiological setting in `POST /api/user/settings`, overriding an activity's modality (`meta.json` write), or uploading/syncing a back-to-back activity on the same date deterministically changes the hash and forces recomputation on next fetch (`FR-007`, `SC-003`).
2. **Daily Cache Key (`daily_source_hash`)**:
   - Extended to include physiological settings (`age`, `max_hr`, `resting_hr`, `weight_kg`) and per-activity `(sport_type, modality, is_indoor, end_time)` in `linked_walks`, ensuring daily timeline badges and `paired_sessions` refresh immediately on override or settings change.
