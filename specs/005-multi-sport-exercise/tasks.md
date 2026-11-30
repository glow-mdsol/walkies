# Tasks: Multi-Sport Exercise Telemetry, Indoor Workouts & Personalized Intensity Zones

**Input**: Design documents from `/specs/005-multi-sport-exercise/`  
**Prerequisites**: [plan.md](./plan.md), [spec.md](./spec.md), [research.md](./research.md), [data-model.md](./data-model.md), [contracts/api-contracts.md](./contracts/api-contracts.md), [quickstart.md](./quickstart.md)

**Tests**: Automated `pytest` unit/integration tests with mocked external services and `npm --prefix frontend run build` verification are MANDATORY per Walkies Constitution Principle IV (NON-NEGOTIABLE).

**Organization**: Tasks are grouped by user story (`US1`–`US5`) to enable independent implementation, incremental delivery, and isolated verification.

## Format: `[ID] [P?] [Story] Description`

- **[P]**: Can run in parallel (different files, no dependencies on incomplete tasks)
- **[Story]**: User story label (`[US1]`–`[US5]`) for story phases only; Setup, Foundational, and Polish phases omit story labels
- Exact repository file paths are included in every task description

---

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Verify clean starting state and scaffold shared frontend sport-formatting utilities needed across components.

- [X] T001 Run baseline backend test suite (`uv run pytest -v` from `backend/`) and frontend production build (`npm --prefix frontend run build`) to confirm a green starting state on branch `005-multi-sport-exercise`
- [X] T002 [P] Create shared sport/modality display metadata and pace/power/cadence formatters (covering canonical `sport_type` values `walking`, `hiking`, `running`, `cycling`, `strength_training`, `hiit`, `swimming`, `rowing`, `yoga`, `cardio`, `winter_sports`, `other` and modalities `aerobic`, `interval`, `resistance`, `mixed`) in `frontend/src/utils/activityTypes.js`

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Core sport taxonomy, database migrations, physiological settings validation, cache invalidation, and backward-compatible API route aliasing that block all user stories.

**⚠️ CRITICAL**: Complete Phase 2 before starting any user story phase.

- [X] T003 Create `backend/telemetry/activity_types.py` defining canonical `sport_type` enum (`walking`, `hiking`, `running`, `cycling`, `strength_training`, `hiit`, `swimming`, `rowing`, `yoga`, `cardio`, `winter_sports`, `other`), FIT SDK `sport`/`sub_sport` enum tables, Garmin Connect `activityType.typeKey` normalizer (mapping unrecognized values to `sport_type="other"`, `modality="mixed"`), `detect_is_indoor(sport_type, sub_sport, track, distance_m)`, `classify_modality(sport_type, sub_sport, activity_points, laps, max_hr_ref)` (returning `aerobic` | `interval` | `resistance` | `mixed` with IHE burst/lap promotion rule), and `is_supported_garmin_activity(act)`, and export them in `backend/telemetry/__init__.py`
- [X] T004 Update `backend/analytics/db.py` to bump `ANALYTICS_VERSION` to `"2026-11-29-v4"`, add idempotent additive migrations for `walk_analytics` (`sport_type TEXT DEFAULT 'walking'`, `sub_sport TEXT`, `modality TEXT DEFAULT 'aerobic'`, `is_indoor INTEGER DEFAULT 0` + index `idx_walk_analytics_sport_modality`) and `user_settings` (`age INTEGER`, `max_hr INTEGER`, `resting_hr INTEGER`, `weight_kg REAL`), enforce physiological validation bounds in `upsert_user_settings` (`age`: `5 <= age <= 110`; `max_hr`: `100 <= max_hr <= 230`; `resting_hr`: `30 <= resting_hr <= 120`; `weight_kg`: `15.0 <= weight_kg <= 300.0`; cross-field `(max_hr or round(208 - 0.7 * age) or 175) - resting_hr >= 20`; nullable clearing via `None`/`""`), update `upsert_walk_analytics` and `analytics_row_to_dict` / `get_user_settings`, and add `get_latest_resting_hr(user_sub, on_or_before_date, lookback_days=30)` querying `daily_wellness_summaries`
- [X] T005 Update `backend/analytics/service.py` to extend `walk_source_hash(source_rows, context_fingerprint=None)` with optional deterministic context fingerprinting (`ANALYTICS_VERSION`, physiological & glycemic settings, `wellness_resting_hr`, same-day sibling activity tuples), extend `daily_source_hash` with physiological settings and linked activity `(sport_type, modality, is_indoor, end_time)`, and include `sport_type`, `sub_sport`, `modality`, `is_indoor` in `analytics_summary_payload` and `list_walk_analytics`
- [X] T006 Update `backend/main.py` so `_load_walk_meta` defaults legacy records lacking `sport_type` to `sport_type="walking"`, `sub_sport=None`, `modality="aerobic"`, `modality_auto="aerobic"`, `modality_override=None`, `modality_source="default"`, `is_indoor=False`, `end_time=None`, and stack canonical `/api/activities/...` route decorators alongside every existing `/api/walks/...` endpoint (`/api/activities`, `/api/activities/upload`, `/api/activities/parse-fit-date`, `/api/activities/{walk_id}/analysis-data`, `/api/activities/{walk_id}/analysis`, `/api/activities/{walk_id}/rename`, `/api/activities/{walk_id}/rate`, `/api/activities/{walk_id}`, `/api/activities/{walk_id}/share-links`) preserving 100% backward compatibility

**Checkpoint**: Foundation ready — multi-sport taxonomy, schema migrations, cache invalidation, and dual `/api/activities` + `/api/walks` routing are in place.

---

## Phase 3: User Story 1 - Multi-Sport Activity Import & Modality Classification (Priority: P1) 🎯 MVP

**Goal**: Parse multi-sport FIT telemetry (sport, sub-sport, laps, cadence, power, speed, temperature), remove walking/hiking-only Garmin sync restrictions, auto-classify physiological modality, and adopt generic Activity copy in navigation and upload flows while preserving 100% of legacy walks and share links.

**Independent Test**: Import/sync running, cycling, and strength workouts alongside overlapping CGM data; verify each session appears in the activity library with detected `sport_type`, canonical `modality`, sport-relevant telemetry (`telemetrySummary`), deduplication on re-sync, and unchanged access to legacy walks and public share links.

### Implementation for User Story 1

- [X] T007 [US1] Extend `_parse_fit_records(data)` in `backend/telemetry/walk_parsers.py` to parse FIT `session` (`global_msg_num == 18`: `sport` field 5, `sub_sport` field 6, `total_elapsed_time` 7, `total_distance` 9, `total_calories` 11, `avg_heart_rate` 16, `max_heart_rate` 17, `avg_cadence` 18, `max_cadence` 19, `avg_power` 20, `max_power` 21), `sport` (`global_msg_num == 12`: fields 0/1 fallback), `lap` (`global_msg_num == 19`: fields 2, 7, 9, 15, 16, 19, 23), and expanded `record` (`global_msg_num == 20`: `cadence` field 4 uint8 invalid `0xFF`, `speed` field 6 uint16 `/1000` invalid `0xFFFF`, `enhanced_speed` field 73 uint32 `/1000` invalid `0xFFFFFFFF`, `power_w` field 7 uint16 invalid `0xFFFF`, `temperature_c` field 13 sint8 invalid `0x7F`), preserving 5-bit compressed timestamp rollover and returning `{"points", "track", "session", "laps"}`
- [X] T008 [US1] Wire FIT session/lap/record sport extraction, `classify_modality`, `detect_is_indoor`, and `telemetrySummary` (`avg_pace_min_km`, `avg_speed_kph`, `avg_power_w`, `max_power_w`, `avg_cadence`, `max_cadence`, `cadence_unit` `"spm"`/`"rpm"`/`None`, `lap_count`, `total_calories`) into `_summary_metrics` and `build_walk_analysis_payload` in `backend/analytics/models/walk_exercise.py`
- [X] T009 [US1] Update `import_single_garmin_activity`, `get_user_walk_windows_and_summaries`, and `auto_import_garmin_workouts_for_dates` in `backend/telemetry/sync_service.py` to replace the `act_type not in ("walking", "hiking")` filter with `is_supported_garmin_activity`, persist `sport_type`, `sub_sport`, `modality`, `modality_auto`, `modality_override`, `modality_source`, `is_indoor`, and `end_time` in `meta.json`, preserve `(garmin_activity_id, start_time)` deduplication, and enrich per-date linked activity summaries
- [X] T010 [US1] Update `POST /api/activities/upload` (`/api/walks/upload`), `POST /api/activities/parse-fit-date` (`/api/walks/parse-fit-date`), and `POST /api/garmin/sync` in `backend/main.py` to remove the `("walking", "hiking")`-only filter, extract and save multi-sport `meta.json` fields on manual FIT upload, return detected `sport_type`/`sub_sport`/`modality`/`is_indoor` from FIT preview, and include `imported_activities` alias alongside `imported_walks` in Garmin sync responses
- [X] T011 [P] [US1] Update `frontend/src/App.jsx` and `frontend/src/components/UploadForm.jsx` to adopt generic **Activity** copy (`"Activities"`, `"Add Activity / Import"`, `"Sync Garmin (Activities + 15m Epochs)"`, `"← Activities"`, `"Shared Activity"`), switch library/upload calls to canonical `/api/activities` endpoints, show sport badges on Garmin activity choices without restricting default selection to walks/hikes, and display detected FIT sport/modality preview on upload

### Tests for User Story 1

- [X] T012 [P] [US1] Create `backend/tests/test_multi_sport_parsing.py` with synthetic binary FIT builders and mocked Garmin clients verifying running/cycling/strength/swimming/unknown-sport FIT parsing (session, sport, lap, cadence, power, speed, compressed timestamps), multi-sport Garmin sync & auto-fetch import + deduplication, manual upload metadata persistence, legacy walk fallback (`sport_type="walking"`, `modality="aerobic"`), and existing `/api/walks/*` & `/api/share/{token}/analysis-data` backward compatibility

**Checkpoint**: User Story 1 (MVP) is complete and independently verifiable via `uv run pytest tests/test_multi_sport_parsing.py -v`.

---

## Phase 4: User Story 2 - Indoor & Non-GPS Workout Analysis (Priority: P1)

**Goal**: Enable full time-aligned glycemic, intensity, cardiac-decoupling/strain, and insulin-potentiation analytics plus time-axis charts for indoor and non-GPS workouts with zero GPS coordinates or zero distance, while cleanly omitting maps and outdoor weather.

**Independent Test**: Import an indoor resistance or stationary cycling FIT workout with HR (and optional power/cadence), zero GPS track, and `0 km` distance plus overlapping CGM/bolus CSV; verify analysis renders cleanly on a time axis (`xAxisMode="time"`), omits the GPS map without errors, and computes non-empty intensity, decoupling/strain, and insulin-overlap metrics.

### Implementation for User Story 2

- [X] T013 [US2] Update `build_walk_analysis_payload` in `backend/analytics/models/walk_exercise.py` to attach `elapsed_min` (float minutes relative to activity start, negative in `-30 min` pre-buffer and positive through `+30 min` post-buffer) to every row in `activity`, `bg`, `basal`, `bolus`, and `smartguard.events`, set `xAxisMode` (`"distance"` when `walk_distance_end > 0.05` km else `"time"`), expose `activityTimeStart`, `activityTimeEnd`, `chartTimeStart`, `chartTimeEnd`, `hrAvailable`, and cleanly skip Open-Meteo weather fetch, route fingerprinting, and route series when `map_track` is empty (`is_indoor`)
- [X] T014 [US2] Update `_stress_decoupling_analytics` (supporting `mode="distance"`, `mode="power"` HR-vs-Watts regression when `power_w` present on `>= 8` points, and `mode="hr_drift"` time-indexed cardiovascular drift/strain when neither distance nor power exists, emitting `elapsed_min` on all series rows) and `_insulin_stress_effect_analytics` (removing the `dist_m <= 0` skip, keeping series rows when `distance_km is None`, computing `hr_load` from `%HRR` scaled by modality potentiation factor `aerobic: 1.0`, `interval: 0.85`, `resistance: 0.70`, `mixed: 0.85`, and attaching `elapsed_min`) in `backend/analytics/models/walk_exercise.py`
- [X] T015 [US2] Update `frontend/src/components/WalkAnalysisView.jsx` to dynamically switch all synchronized Recharts `<XAxis>` components and row-merging Maps between `distance_km` (`unit=" km"`) and `elapsed_min` (`unit=" min"`) based on `xAxisMode` (`syncId="activitySync"`), omit the Leaflet Route Map and Weather cards when `is_indoor` or `!mapTrack.length` (rendering a clean `"Indoor / Non-GPS Session"` badge instead), render `telemetrySummary` pills (Avg/Peak Power, Cadence, Pace) when present, and show a non-crashing notice when `hrAvailable === false`

### Tests for User Story 2

- [X] T016 [P] [US2] Create `backend/tests/test_indoor_hrr_analytics.py` covering indoor non-GPS workouts (indoor cycling with power, zero-distance indoor strength HR-only, missing HR telemetry edge case), verifying `is_indoor=True`, `xAxisMode="time"`, pre/post `elapsed_min` BG/basal/bolus alignment, non-empty `stressAnalytics` (`power` & `hr_drift` modes) and `insulinStressEffect` summaries, and skipped weather/route calls

**Checkpoint**: User Stories 1 and 2 both work independently; indoor and outdoor multi-sport workouts render complete analytics.

---

## Phase 5: User Story 3 - Personalized Heart Rate Reserve (`%HRR`) Intensity Zones (Priority: P2)

**Goal**: Replace hardcoded `175 bpm` and fixed absolute HR zone bins with personalized ACSM Karvonen `%HRR` zones driven by user-configured `max_hr` (or Tanaka `208 - 0.7 * age`) and `resting_hr` (or synced Garmin daily wellness resting HR), plus `weight_kg`-personalized Scott et al. (2021) recovery carbohydrate gram estimates and instant cache invalidation.

**Independent Test**: Save `max_hr`, `resting_hr` (or leave blank to draw from `daily_wellness_summaries.resting_hr`), and `weight_kg` in User Settings; open an activity analysis and verify Light (`<40% HRR`), Moderate (`40–59% HRR`), and Vigorous (`>=60% HRR`) zones, `hrBasis` provenance, IHE burst threshold (`>=85% HRmax`), and `0.4 g/kg` bedtime recovery carbs recalculate deterministically and invalidate stale cache within 2 seconds.

### Implementation for User Story 3

- [X] T017 [US3] Implement `resolve_hr_basis(user_settings, wellness_resting_hr)` in `backend/analytics/models/walk_exercise.py` (precedence: `user_max_hr` → `age_tanaka` `round(208 - 0.7 * age)` → `default_fallback` `175`; `user_resting_hr` → `wellness_sync` → `default_fallback` `60`; safety guard ensuring `hr_max - hr_rest >= 20`), refactor `_intensity_glucose_analytics` to compute ACSM Karvonen `%HRR` zones (`Light` `<40%`, `Moderate` `40–59%`, `Vigorous` `>=60%` with `label`, `hrr_range`, `bpm_range`, `minutes`, `pct_time`, `samples`, `bg_std`, `bg_slope_per_hour`), update `_detect_ihe_bursts` to use personalized `hr_max` (`0.85 * hr_max`), and return `hrBasis` in `build_walk_analysis_payload`
- [X] T018 [US3] Wire `user_settings` and `get_latest_resting_hr(user_sub, activity_date)` into `get_walk_analysis_data` and `walk_source_hash` context fingerprinting in `backend/main.py` and `backend/analytics/service.py`, and return HTTP `400` with descriptive detail on physiological validation errors in `POST /api/user/settings` (`/api/settings`) so updating `age`, `max_hr`, `resting_hr`, or `weight_kg` invalidates cached analytics immediately
- [X] T019 [US3] Add Scott et al. (2021) weight-based recovery carbohydrate calculations (`bedtime_recovery_carbs_g = round(0.4 * weight_kg)` when `weight_kg` is set else `None`, `bedtime_recovery_formula = "0.4 g/kg (Scott et al., 2021)"`, `endurance_refuel_g_per_h` `"round(1.0*w)–round(1.2*w) g/h"` for `>= 1.5 h` aerobic/interval sessions, and `weight_kg`) to `_exercise_risk_profile` in `backend/analytics/models/walk_exercise.py`
- [X] T020 [P] [US3] Add a **Physiological Profile (Heart Rate Zones & Recovery)** section inside the Clinical Settings tab in `frontend/src/components/UserSettings.jsx` with inputs for `age` (`5–110`), `max_hr` (`100–230` bpm), `resting_hr` (`30–120` bpm, noting automatic Garmin daily wellness fallback when blank), and `weight_kg` (`15–300` kg) with inline `resting_hr < max_hr - 19` validation, and update Garmin tab copy from `"walking & hiking activities"` to all recorded exercise activities
- [X] T021 [P] [US3] Update `frontend/src/components/WalkAnalysisView.jsx` to display the `hrBasis` provenance pill, render Light/Moderate/Vigorous `%HRR` zone summaries and personalized HR color thresholds (replacing hardcoded `<110`/`110–129`/`130–149`/`150+` constants in `hrColor` and map legend), and display concrete `bedtime_recovery_carbs_g` alongside the `0.4 g/kg` formula when `weight_kg` is configured

### Tests for User Story 3

- [X] T022 [P] [US3] Extend `backend/tests/test_indoor_hrr_analytics.py` with tests covering Karvonen `%HRR` zone boundaries, Tanaka `208 - 0.7 * age` fallback, `daily_wellness_summaries.resting_hr` auto-lookup, anomalous wellness resting HR safety guard, personalized `>=85% HRmax` IHE burst threshold, `weight_kg` `0.4 g/kg` bedtime carb computation, settings range/cross-field HTTP `400` validation, and immediate cache invalidation when physiological settings change

**Checkpoint**: User Story 3 is complete; personalized `%HRR` zones and `weight_kg` recovery metrics recalculate deterministically across all activities.

---

## Phase 6: User Story 4 - Modality-Aware Glycemic Context & Paired Session Order Detection (Priority: P2)

**Goal**: Tailor retrospective glycemic risk interpretations and next-session preparation notes to each activity's physiological modality (`aerobic`, `interval`, `resistance`, `mixed`) and diabetes therapy regimen with explicit non-diagnostic disclaimers, and detect same-day back-to-back exercise sessions separated by `<= 60 min` (e.g., resistance before aerobic per Yardley et al., 2012).

**Independent Test**: Compare aerobic, interval, and resistance workouts of similar duration/starting BG to confirm modality-tailored risk notes and disclaimers; import two same-day workouts separated by `15 min` (strength before run) and verify both single-activity and daily views display the `resistance_before_aerobic` paired sequence with order context and combined BG delta.

### Implementation for User Story 4

- [X] T023 [US4] Update `_exercise_risk_profile` in `backend/analytics/models/walk_exercise.py` to tailor `prewalk` target ranges, `modality_summary`, intensity-stratified bolus/basal/carb adjustments across `aerobic`, `interval`, `resistance`, and `mixed` (Riddell 2017/2023, Parent 2024, Scott 2021), adapt guidance for `diabetic_lifestyle` and `non_diabetic_cgm`/`non_diabetic` regimens (Kanaley 2022, Bowler 2023; suppressing insulin dosing reductions for non-insulin regimens), include the mandatory non-diagnostic `disclaimer`, and expose `nextActivity` alongside identical `nextWalk` alias for backward compatibility
- [X] T024 [US4] Implement `detect_paired_sessions(day_activities, max_gap_minutes=60)` in `backend/analytics/models/walk_exercise.py` (detecting consecutive same-day activities with `-5.0 <= gap_minutes <= 60.0`, classifying `order_pattern` as `resistance_before_aerobic`, `aerobic_before_resistance`, `resistance_before_interval`, `interval_before_aerobic`, `same_modality`, or `other_sequence`, attaching Yardley et al. 2012 clinical notes and `combined_bg_delta_mmol`), expose `pairedSessions` in `build_walk_analysis_payload`, and integrate `paired_sessions` + enriched `linked_walks` / `linked_activities` alias into `compute_daily_correlation` in `backend/analytics/models/daily_correlation.py`
- [X] T025 [US4] Pass same-day sibling activities into `get_walk_analysis_data` and `walk_source_hash` context fingerprinting in `backend/main.py` so uploading, syncing, or overriding a sibling activity on the same date updates `pairedSessions` deterministically
- [X] T026 [P] [US4] Update `frontend/src/components/WalkAnalysisView.jsx` and `frontend/src/components/DailyAggregateView.jsx` to render modality-specific glycemic context, non-diagnostic disclaimer banner, sport/modality badges on daily linked activities, and paired-session sequence callout cards (`Resistance → Aerobic`, gap duration, clinical note, combined BG delta)

### Tests for User Story 4

- [X] T027 [P] [US4] Create `backend/tests/test_modality_paired_sessions.py` verifying modality-specific risk profiles (`aerobic` vs `interval` vs `resistance` vs `mixed`), insulin vs non-insulin regimen adaptation, explicit non-diagnostic disclaimer, `nextWalk`/`nextActivity` backward compatibility, and paired-session detection (`resistance_before_aerobic`, `aerobic_before_resistance`, `<=60 min` threshold vs `>60 min` unlinked) across both single-activity and `/api/daily/{date}/analysis` responses

**Checkpoint**: User Story 4 is complete; modality-tailored clinical interpretations and paired-session sequence detection work end-to-end.

---

## Phase 7: User Story 5 - Multi-Sport Activity Library Filtering & Modality Override (Priority: P3)

**Goal**: Enable fast filtering of the activity library by `sport_type` and `modality` and allow users to override any activity's modality classification in `<= 2` clicks with persisted updates and immediate analytics recomputation.

**Independent Test**: Filter the library by sport (e.g., `running`) and modality (e.g., `resistance`) to verify only matching activities display; override an activity imported as `other`/`mixed` to `resistance` via the UI/API and verify persistence, cache invalidation, and updated badges across both the activity library and daily timeline.

### Implementation for User Story 5

- [X] T028 [US5] Add optional `?sport_type=` (comma-separated or single) and `?modality=` query filters to `GET /api/activities` (`/api/walks` alias) and implement `POST /api/activities/{activity_id}/modality` (`/api/walks/{walk_id}/modality` alias) in `backend/main.py` accepting `{"modality": "aerobic" | "interval" | "resistance" | "mixed" | "auto" | null}` (returning `400` on invalid value, `404` on missing or cross-tenant activity), updating `meta.json`, logging with `extra={"user_sub": user_sub}`, and triggering deterministic analytics recomputation
- [X] T029 [P] [US5] Update `frontend/src/components/WalkList.jsx` with interactive Sport filter chips (`All Sports` + dynamic library sports) and Modality filter chips (`All Modalities`, `Aerobic`, `Interval`, `Resistance`, `Mixed`), sport/modality/indoor badges, sport-appropriate summary metric pills (Pace/Distance for runs, Power/Cadence/Distance for rides, Duration/Avg HR for indoor strength, BG Δ, TiR), and generic Activity copy (`"No activities yet..."`, `"Delete activity"`)
- [X] T030 [P] [US5] Add a 2-click inline Modality override selector (`POST /api/activities/{id}/modality`) in `frontend/src/components/WalkAnalysisView.jsx` that persists the override (or resets to `"Auto"`), refreshes the analysis view immediately, and notifies `App.jsx` so the Activity list badge updates without a full page reload

### Tests for User Story 5

- [X] T031 [P] [US5] Extend `backend/tests/test_modality_paired_sessions.py` with tests covering `GET /api/activities?sport_type=...&modality=...` filtering, `POST /api/activities/{id}/modality` override and reset-to-auto persistence, invalid modality `400` error, cross-tenant `404` isolation, and immediate recomputation reflected in both single-activity and daily timeline endpoints

**Checkpoint**: All 5 user stories (`US1`–`US5`) are independently complete and verified.

---

## Phase 8: Polish & Cross-Cutting Concerns

**Purpose**: Documentation synchronization, full regression test verification, frontend build gate, and quickstart validation across all stories.

- [X] T032 [P] Synchronize project documentation (`AGENTS.md`, `CLAUDE.md`, `Analysis.md`, `README.md`) to document the canonical Activity model, `/api/activities/*` routes (+ `/api/walks/*` aliases), `backend/telemetry/activity_types.py`, physiological `user_settings` fields (`age`, `max_hr`, `resting_hr`, `weight_kg`), `%HRR` zones, indoor analytics, paired sessions, and `ANALYTICS_VERSION = "2026-11-29-v4"`
- [X] T033 Run the full backend test suite (`uv run pytest -v` from `backend/`) and confirm 100% pass rate with zero regressions across legacy and new multi-sport tests
- [X] T034 Run the frontend production build (`npm --prefix frontend run build`) and confirm zero syntax or Vite bundling errors
- [X] T035 Validate all five end-to-end scenarios and legacy backward-compatibility checks listed in `specs/005-multi-sport-exercise/quickstart.md`

---

## Dependencies & Execution Order

### Phase Dependencies
- **Phase 1 (Setup)**: No dependencies — start immediately.
- **Phase 2 (Foundational)**: Depends on Phase 1 — **BLOCKS** all user story phases (`US1`–`US5`).
- **Phase 3 (`US1`, P1 — MVP)**: Depends on Phase 2; delivers multi-sport FIT parsing, Garmin multi-sport sync, modality auto-classification, and generic Activity navigation.
- **Phase 4 (`US2`, P1)**: Depends on Phase 2 (and benefits from T007/T008 in `US1` for FIT power/indoor fields); delivers full indoor non-GPS time-axis analytics and UI.
- **Phase 5 (`US3`, P2)**: Depends on Phase 2 (specifically T004 `user_settings` columns & `get_latest_resting_hr`); replaces hardcoded `175 bpm` zones with `%HRR` and adds `weight_kg` recovery carbs.
- **Phase 6 (`US4`, P2)**: Depends on Phase 2 + `US1` modality metadata (and integrates cleanly with `US3` `%HRR` intensity/weight_kg); delivers modality-aware risk profiles and `<= 60 min` paired-session detection.
- **Phase 7 (`US5`, P3)**: Depends on Phase 2 + `US1` sport/modality metadata; delivers library filter chips and 2-click modality override endpoint/UI.
- **Phase 8 (Polish)**: Depends on completion of Phases 3–7.

### Parallel Opportunities
- **Phase 1**: `T001` and `T002` run in parallel.
- **Phase 3 (`US1`)**: Frontend copy/upload update (`T011`) and multi-sport test suite (`T012`) can run in parallel once `T007`–`T010` contracts are set.
- **Phase 5 (`US3`)**: Frontend settings (`T020`), analysis HRR display (`T021`), and pytest coverage (`T022`) touch distinct files and run in parallel after `T017`–`T019`.
- **Phase 6 (`US4`)**: Frontend UI rendering (`T026`) and pytest suite (`T027`) run in parallel after `T023`–`T025`.
- **Phase 7 (`US5`)**: `WalkList.jsx` filtering (`T029`), `WalkAnalysisView.jsx` inline override (`T030`), and API tests (`T031`) run in parallel after `T028`.

### Parallel Example: User Story 3 (`%HRR` & `weight_kg`)
```text
# After backend %HRR & cache wiring (T017-T019), run in parallel:
- T020 [P] [US3]: Physiological Profile form in frontend/src/components/UserSettings.jsx
- T021 [P] [US3]: %HRR zone bars & recovery carbs display in frontend/src/components/WalkAnalysisView.jsx
- T022 [P] [US3]: %HRR, Tanaka, wellness resting_hr & cache-invalidation tests in backend/tests/test_indoor_hrr_analytics.py
```

---

## Implementation Strategy

### MVP First (User Stories 1 & 2 — P1 Core)
1. Complete **Phase 1 (Setup)** + **Phase 2 (Foundational)**.
2. Complete **Phase 3 (`US1`)** → validate multi-sport FIT ingestion, Garmin multi-sport sync, and 100% legacy walk/share compatibility (`test_multi_sport_parsing.py`).
3. Complete **Phase 4 (`US2`)** → validate zero-distance indoor workouts on time-axis charts (`test_indoor_hrr_analytics.py`).

### Incremental Delivery
4. Add **Phase 5 (`US3`)** → personalized `%HRR` zones + `weight_kg` recovery estimates + instant settings cache invalidation.
5. Add **Phase 6 (`US4`)** → modality-aware glycemic risk/prep context + `<= 60 min` paired-session order detection.
6. Add **Phase 7 (`US5`)** → sport/modality library filter chips + 2-click modality override.
7. Complete **Phase 8 (Polish)** → docs sync, full `uv run pytest -v`, `npm --prefix frontend run build`, and `quickstart.md` verification before opening the PR.
