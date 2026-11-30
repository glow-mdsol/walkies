# Quickstart & Validation Scenarios: Multi-Sport Exercise Telemetry

**Feature**: `005-multi-sport-exercise`  
**Date**: 2026-11-29  
**Spec**: [spec.md](./spec.md)

Use this checklist after implementation to verify every user story (`US1–US5`), edge case, and quality gate end-to-end.

---

## 1. Local Development Setup

```bash
# Backend (from backend/ directory)
cd backend
WALKIES_DEV_BYPASS_AUTH=1 uv run uvicorn main:app --host 0.0.0.0 --port 8000 --reload

# Frontend (from repository root, second terminal)
npm --prefix frontend run dev
```

Open `http://localhost:5173`. With `WALKIES_DEV_BYPASS_AUTH=1`, you are signed in as the local dev user without OAuth setup.

---

## 2. End-to-End Validation Scenarios

### Scenario 1 — Multi-Sport FIT Ingestion & Classification (`US1`, `FR-001`, `FR-002`, `FR-003`)
1. Open the **Add Activity / Import** tab (`UploadForm`).
2. Upload an outdoor **Running** FIT file (with HR, cadence, speed, GPS) + overlapping CGM CSV, and an outdoor **Cycling** FIT file (with HR, power, cadence, GPS).
3. Verify both appear in the **Activities** library with their respective sport badges (`Running`, `Cycling`) and modality tags (`Aerobic` or `Interval` if IHE bursts/interval laps present).
4. Open the Cycling analysis and verify **Avg/Max Power (W)**, **Avg Cadence (rpm)**, and **Avg Speed (km/h)** appear alongside the GPS map and distance-aligned BG chart.
5. Trigger Garmin sync (`POST /api/garmin/sync` or mocked auto-fetch) containing running, strength, and walking activities; verify all three import without filtering out non-walks and deduplicate on re-sync.

### Scenario 2 — Indoor Non-GPS Workout Analysis (`US2`, `FR-004`, `FR-011`, `SC-002`)
1. Upload an indoor **Strength Training** or **Indoor Cycling** FIT file with HR timestamps (and optional power/cadence) but **zero GPS coordinates** and **`0 km` distance**, plus overlapping CGM + bolus CSV.
2. Open the activity analysis view:
   - Verify the GPS Route Map card and Weather card are cleanly omitted (replaced by an `"Indoor / Non-GPS Session"` indicator — no broken Leaflet canvas or `"No GPS"` error card).
   - Verify all synchronized charts render smoothly against **elapsed time (`min`)** (`xAxisMode === "time"`), including pre-activity (`-30 min`) and post-activity (`+30 min`) BG context.
   - Verify `intensityAnalytics`, `stressAnalytics` (`mode: "power"` or `"hr_drift"`), and `insulinStressEffect` (active IOB overlap multiplier) all compute non-empty metrics.

### Scenario 3 — Personalized `%HRR` Zones & Weight-Based Recovery (`US3`, `FR-005`, `FR-006`, `FR-007`, `SC-003`)
1. Open **Settings → Clinical Settings → Physiological Profile**.
2. Try saving invalid bounds (`resting_hr: 170`, `max_hr: 180`) → verify validation rejects the input with a clear error message.
3. Save valid values (`max_hr: 190`, `resting_hr: 50`, `weight_kg: 75`).
4. Re-open any activity analysis within 2 seconds:
   - Verify `hrBasis` displays `HRR: 50–190 bpm (Max HR: user, Rest HR: user)`.
   - Verify Light (`<106 bpm`), Moderate (`106–133 bpm`), and Vigorous (`>=134 bpm`) `%HRR` zones recalculated deterministically.
   - Verify post-exercise recovery guidance displays `30 g` (`0.4 g/kg` Scott et al., 2021) for the `75 kg` setting.
5. Clear `resting_hr` (blank) when Garmin daily wellness records exist → verify `hrBasis.hr_rest_source === "wellness_sync"`.

### Scenario 4 — Modality-Aware Glycemic Context & Paired Sessions (`US4`, `FR-008`, `FR-009`)
1. Compare the **Glucose / Diabetes** analysis tab on a **Resistance** session vs an **Aerobic** session vs an **Interval/HIIT** session:
   - Verify each shows modality-specific expected glycemic behavior, tailored next-session prep notes, and the explicit non-diagnostic disclaimer.
2. Import two same-day sessions separated by `<= 60 min`: a `strength_training` (`resistance`) session ending at `08:00` followed by a `running` (`aerobic`) session starting at `08:15`.
3. Open either activity's analysis AND open **Daily & Trends** for that date:
   - Verify both views surface the `resistance_before_aerobic` paired session badge (gap `15 min`) noting Yardley et al. (2012) drop-attenuation context alongside the observed glycemic trajectory.

### Scenario 5 — Library Filtering, 2-Click Modality Override & Legacy Backward Compatibility (`US5`, `FR-010`, `SC-004`, `SC-005`)
1. In the **Activities** library, click a Sport filter chip (e.g., `Running`) and then a Modality chip (e.g., `Resistance`) → verify the list narrows immediately.
2. Open an activity tagged `Other / Mixed`, click the inline Modality selector, and choose `Resistance` (<= 2 clicks):
   - Verify `POST /api/activities/{id}/modality` persists `modality_override: "resistance"`, recomputes analytics, and updates badges in both the Activity list and Daily Timeline.
3. Verify a pre-existing legacy walk directory (lacking `sport_type` in `meta.json`) and its existing `/api/share/{token}/analysis-data` public link both load cleanly as `Walking / Aerobic` with zero errors.

---

## 3. Automated Quality Gates (Required Before PR)

```bash
# 1. Full backend test suite (all external APIs mocked)
cd backend
uv run pytest -v

# 2. Targeted new multi-sport test suites
uv run pytest tests/test_multi_sport_parsing.py tests/test_indoor_hrr_analytics.py tests/test_modality_paired_sessions.py -v

# 3. Frontend production build
cd ..
npm --prefix frontend run build
```

All pytest tests and the Vite production build must exit with code `0`.
