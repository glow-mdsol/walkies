# API & UI Contracts: Multi-Sport Exercise Telemetry, Indoor Workouts & Personalized Intensity Zones

**Feature**: `005-multi-sport-exercise`  
**Date**: 2026-11-29  
**Spec**: [spec.md](./spec.md) | **Data Model**: [data-model.md](./data-model.md)

All endpoints enforce Google OAuth Bearer authentication (or `WALKIES_DEV_BYPASS_AUTH=1` in dev mode) and strict per-user `user_sub` tenant isolation, except public scoped share endpoints (`/api/share/{token}/...` and `/api/shared/{token}/...`). All glucose values in JSON responses remain in canonical `mmol/L`; the frontend converts to `mg/dL` when `user_settings.glucose_unit === "mg/dL"`.

---

## 1. Canonical Activity Endpoints & Backward-Compatible `/api/walks` Aliases

Every canonical `/api/activities/...` route shares its exact FastAPI handler with the legacy `/api/walks/...` route so 100% of existing clients, tests, bookmarks, and public share links remain unaffected (`FR-010`, `SC-004`).

| Method | Canonical Route | Legacy Alias (100% Preserved) | Purpose |
| :--- | :--- | :--- | :--- |
| `GET` | `/api/activities` | `/api/walks` | List user's activities with optional `?sport_type=` and `?modality=` filters |
| `POST` | `/api/activities/upload` | `/api/walks/upload` | Upload FIT (+ optional CSV/GPX); extracts sport/sub-sport/modality/indoor metadata |
| `POST` | `/api/activities/parse-fit-date` | `/api/walks/parse-fit-date` | Parse start date + detected `sport_type`, `sub_sport`, `modality`, `is_indoor` from uploaded FIT |
| `GET` | `/api/activities/{activity_id}/analysis-data` | `/api/walks/{walk_id}/analysis-data` | Return full multi-sport / indoor-capable analysis payload (`ETag` + `Cache-Control`) |
| `GET` | `/api/activities/{activity_id}/analysis` | `/api/walks/{walk_id}/analysis` | Return cached/recomputed analysis summary |
| `POST` | `/api/activities/{activity_id}/rename` | `/api/walks/{walk_id}/rename` | Rename activity |
| `POST` | `/api/activities/{activity_id}/rate` | `/api/walks/{walk_id}/rate` | Update rating (`1–5`) |
| `POST` | `/api/activities/{activity_id}/modality` | `/api/walks/{walk_id}/modality` | **NEW**: Set or clear (`null`/`"auto"`) user modality override and recompute analytics |
| `DELETE` | `/api/activities/{activity_id}` | `/api/walks/{walk_id}` | Delete activity directory & analytics cache |
| `GET`/`POST` | `/api/activities/{activity_id}/share-links` | `/api/walks/{walk_id}/share-links` | List / create public read-only share link (`share_type='walk'` preserved for compatibility) |

---

## 2. Endpoint Contracts

### 2.1 `GET /api/activities` (alias: `GET /api/walks`)
**Query Parameters (optional)**:
- `sport_type`: comma-separated or single canonical sport type (e.g., `running`, `cycling`, `strength_training`)
- `modality`: `aerobic` | `interval` | `resistance` | `mixed`

**Response (`200 OK`)**: Array of activity summary objects (preserving all legacy keys and adding multi-sport fields):
```json
[
  {
    "id": "550e8400-e29b-41d4-a716-446655440000",
    "date": "2026-11-28",
    "name": "Indoor Cycling Intervals",
    "start_time": "2026-11-28T07:30:00+00:00",
    "end_time": "2026-11-28T08:15:00+00:00",
    "rating": 4,
    "sport_type": "cycling",
    "sub_sport": "indoor_cycling",
    "modality": "interval",
    "modality_source": "auto",
    "is_indoor": true,
    "distance_km": 0.0,
    "duration_h": 0.75,
    "avg_hr": 148.2,
    "avg_power_w": 208.0,
    "avg_cadence": 88.0,
    "bg_delta": -1.1,
    "tir_pct": 94.0,
    "has_cgm": true
  }
]
```

### 2.2 `POST /api/activities/{activity_id}/modality` (alias: `POST /api/walks/{walk_id}/modality`)
**Request Body**:
```json
{
  "modality": "resistance"
}
```
- Allowed values: `"aerobic"`, `"interval"`, `"resistance"`, `"mixed"`, `"auto"`, or `null` (reverts to auto-classified modality).
- Invalid values return `400 Bad Request` / `422 Unprocessable Entity`.
- Non-existent or other-tenant `activity_id` returns `404 Not Found`.

**Response (`200 OK`)**:
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "sport_type": "other",
  "modality": "resistance",
  "modality_auto": "mixed",
  "modality_override": "resistance",
  "modality_source": "override",
  "analytics_recomputed": true
}
```

### 2.3 `GET /api/activities/{activity_id}/analysis-data` (alias: `GET /api/walks/{walk_id}/analysis-data`)
Preserves all existing top-level keys (`id`, `date`, `name`, `rating`, `activity`, `bg`, `basal`, `bolus`, `phaseAnalytics`, `intensityAnalytics`, `sensorGaps`, `recoveryPhases`, `riskProfile`, `smartguard`, `weather`, `windProfile`, `windRose`, `stressAnalytics`, `insulinStressEffect`, `stressTrend`, `mapTrack`, `mapHourMarkers`, `timeMarkers`, `walkDistanceStart`, `walkDistanceEnd`, `chartDistanceStart`, `chartDistanceEnd`, `metrics`, `user_settings`) and adds:

```json
{
  "sport_type": "strength_training",
  "sub_sport": "strength_training",
  "modality": "resistance",
  "modality_auto": "resistance",
  "modality_override": null,
  "modality_source": "auto",
  "is_indoor": true,
  "xAxisMode": "time",
  "activityTimeStart": 0.0,
  "activityTimeEnd": 45.0,
  "chartTimeStart": -30.0,
  "chartTimeEnd": 75.0,
  "hrAvailable": true,
  "hrBasis": {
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
  },
  "telemetrySummary": {
    "avg_pace_min_km": null,
    "avg_speed_kph": null,
    "avg_power_w": null,
    "max_power_w": null,
    "avg_cadence": null,
    "max_cadence": null,
    "cadence_unit": null,
    "lap_count": 4,
    "total_calories": 310
  },
  "pairedSessions": [
    {
      "first_activity_id": "uuid-1",
      "second_activity_id": "uuid-2",
      "first_name": "Upper Body Strength",
      "second_name": "Treadmill Run",
      "first_sport_type": "strength_training",
      "second_sport_type": "running",
      "first_modality": "resistance",
      "second_modality": "aerobic",
      "gap_minutes": 15.0,
      "order_pattern": "resistance_before_aerobic",
      "clinical_note": "...",
      "combined_bg_delta_mmol": -0.8
    }
  ],
  "riskProfile": {
    "modality": "resistance",
    "modality_summary": "Resistance/strength sessions typically produce smaller acute glucose drops (or mild transient rises) than continuous aerobic exercise, while still increasing delayed 6–12 h insulin sensitivity (Riddell et al., 2023).",
    "disclaimer": "Informational retrospective decision-support only; not medical advice or a dosing prescription. Consult your diabetes care team before adjusting insulin therapy.",
    "prewalk": { "...": "preserved keys" },
    "during": { "...": "preserved keys" },
    "recovery": { "...": "preserved keys" },
    "nextActivity": {
      "modality": "resistance",
      "target_bg_range": [5.0, 10.0],
      "intensity": "moderate",
      "basal_reduction_pct": 20,
      "basal_timing_min": 90,
      "bolus_reduction_pct": 0,
      "carbs_per_hour_g": 0,
      "total_carbs_g": 0,
      "recovery_bolus_reduction_pct": 25,
      "recovery_basal_reduction_h": 9,
      "bedtime_recovery_carbs_g": 30,
      "bedtime_recovery_formula": "0.4 g/kg (Scott et al., 2021)",
      "endurance_refuel_g_per_h": null,
      "weight_kg": 75.0,
      "cl_temp_target_mmol": 8.3,
      "cl_temp_target_mgdl": 150,
      "cl_temp_start_min_before": 90,
      "regimen_guidance": "..."
    },
    "nextWalk": { "...": "identical alias to nextActivity for 100% backward compatibility" }
  }
}
```
- **Timeline Points Contract**: Every row in `activity`, `bg`, `basal`, `bolus`, `smartguard.events`, `stressAnalytics.series`, and `insulinStressEffect.series` includes `elapsed_min` (float minutes relative to activity start) alongside `distance_km` (`float | null`).
- **`stressAnalytics` Contract**: Includes `mode: "distance" | "power" | "hr_drift"` and populates `series` + `summary` even when `is_indoor === true` and `distance_km === null`.
- **`insulinStressEffect` Contract**: Includes `modality_factor` and `hr_basis` in `defaults`, and populates `series` + `summary` for indoor non-GPS workouts when active IOB overlaps heart rate telemetry.

### 2.4 `GET / POST /api/user/settings` (alias: `/api/settings`)
Extends existing settings JSON payload with four optional physiological profile fields:
```json
{
  "age": 38,
  "max_hr": 182,
  "resting_hr": 54,
  "weight_kg": 75.0
}
```
- **Validation**:
  - `age`: `null` or integer `5..110`
  - `max_hr`: `null` or integer `100..230`
  - `resting_hr`: `null` or integer `30..120`
  - `weight_kg`: `null` or float `15.0..300.0`
  - Cross-check: `(max_hr or round(208 - 0.7 * age) or 175) - resting_hr >= 20` when `resting_hr` is provided; violations return `400 Bad Request` with clear message.
- **Side Effect**: Saving any change to `age`, `max_hr`, `resting_hr`, or `weight_kg` updates `user_settings`, which changes the deterministic `context_fingerprint` so cached activity and daily analytics recompute on next read (`FR-007`, `SC-003`).

### 2.5 `GET /api/daily/{date}/analysis` & `GET /api/daily/range`
- Each item in `linked_walks` (and alias `linked_activities`) includes `sport_type`, `sub_sport`, `modality`, `is_indoor`, `end_time`, `duration_h`.
- Adds top-level `paired_sessions: [...]` on single-day analysis (and per-day entries in range summary) when two or more activities occur within `<= 60 min` on that date (`FR-009`).

### 2.6 Garmin Sync Contracts (`POST /api/garmin/sync` & `POST /api/garmin/auto-fetch`)
- Removes the `("walking", "hiking")`-only filter; all Garmin exercise activity types returned for the lookback window are eligible for import, normalized through `activity_types.py`, deduplicated by `(garmin_activity_id, start_time)`, and aligned with CGM events.
- Response summary preserves `imported_walks` count/list alongside `imported_activities` alias for backward compatibility.

---

## 3. Frontend UI Contract (`FR-010`, `FR-011`, `FR-013`, `SC-005`)

1. **Generic Activity Terminology**:
   - Navigation tabs (`App.jsx`): `"Activities"`, `"Daily & Trends"`, `"Add Activity / Import"` (replacing `"Walks"`, `"New Walk / Import"`).
   - Header sync button: `"Sync Garmin (Activities + 15m Epochs)"`; back button: `"← Activities"`; shared banner: `"Shared Activity"`.
2. **Activity Library Filtering (`WalkList.jsx`)**:
   - Sport filter chips (`All Sports`, dynamically populated from user's library sports: `Walking`, `Hiking`, `Running`, `Cycling`, `Strength`, `HIIT`, `Swimming`, etc.) + Modality filter chips (`All Modalities`, `Aerobic`, `Interval`, `Resistance`, `Mixed`).
   - Each card displays a sport badge + modality pill + indoor indicator (when `is_indoor`), plus sport-appropriate metric pills (e.g., Pace/Distance for Running, Power/Cadence/Distance for Cycling, Duration/Avg HR for Indoor Strength, BG Δ, TiR).
3. **Activity Analysis View (`WalkAnalysisView.jsx`)**:
   - Displays Sport badge, Indoor badge (if `is_indoor`), and an inline **Modality selector dropdown/popover** allowing the user to override modality in **2 clicks or fewer** (`SC-005`) via `POST /api/activities/{id}/modality`, refreshing the analysis immediately.
   - **Indoor & Time-Axis Support**: When `xAxisMode === "time"`, all synchronized charts plot against `elapsed_min` (`min`) with `syncId="activitySync"`. When `!mapTrack.length` / `is_indoor`, omit the Route Map card and Weather card cleanly and show a compact `"Indoor / Non-GPS Session"` banner.
   - **Personalized `%HRR` Display**: Show `hrBasis` summary badge (e.g., `HRR: 54–182 bpm (Max HR: user, Rest HR: Garmin wellness)`), Light / Moderate / Vigorous `%HRR` zone bars, and sport telemetry pills (Avg/Peak Power, Cadence, Pace) when present.
   - **Modality-Aware Risk & Paired Sessions**: Render modality summary, non-diagnostic disclaimer, weight-based recovery gram estimate (`0.4 g/kg` formula + grams when `weight_kg` set), and Paired Session banner when `pairedSessions.length > 0`.
4. **Physiological Profile Settings (`UserSettings.jsx`)**:
   - Add a **Physiological Profile (Heart Rate Zones & Recovery)** subsection inside the Clinical Settings tab with inputs for `Age (years)`, `Max Heart Rate (bpm)`, `Resting Heart Rate Override (bpm)` (with note that Garmin daily wellness resting HR is used automatically when blank), and `Body Weight (kg)`, with client-side + server-side validation (`resting_hr < max_hr - 19`).
