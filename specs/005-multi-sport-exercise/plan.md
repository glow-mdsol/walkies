# Implementation Plan: Multi-Sport Exercise Telemetry, Indoor Workouts & Personalized Intensity Zones

**Branch**: `005-multi-sport-exercise` | **Date**: 2026-11-29 | **Spec**: [spec.md](./spec.md)

**Input**: Feature specification from `/specs/005-multi-sport-exercise/spec.md`

---

## Summary

Generalize Walkies from an outdoor walking/hiking tracker into a first-class multi-sport **Activity** and glycemic-management platform (where walking is simply one example sport type) while maintaining 100% backward compatibility with existing walk directories, IDs, `/api/walks/...` endpoints, and public share links. Key pillars:
1. **Multi-Sport FIT Ingestion & Normalization**: Extend the zero-dependency binary FIT parser (`walk_parsers.py`) to parse `session` (18), `sport` (12), `lap` (19), and expanded `record` (20: cadence, power, speed, temperature) messages; normalize FIT & Garmin Connect sport types into a canonical taxonomy (`activity_types.py`) and auto-classify physiological modalities (`aerobic`, `interval`, `resistance`, `mixed`) grounded in T1DEXI (Riddell et al., 2023) and Parent et al. (2024); remove the `("walking", "hiking")`-only filters in Garmin sync & auto-fetch.
2. **Indoor & Non-GPS Workout Analytics**: Introduce time-indexed `elapsed_min` series and `xAxisMode` (`"distance"` | `"time"`) across backend analytics and Recharts views; support power-based and HR-drift indoor decoupling plus time-indexed insulin-exertion potentiation without requiring `distance_m > 0`; gracefully omit GPS route maps and outdoor weather fetches for non-GPS sessions.
3. **Personalized `%HRR` Intensity Zones & `weight_kg` Recovery**: Add validated optional `age`, `max_hr`, `resting_hr`, and `weight_kg` columns to `user_settings`; replace hardcoded `175 bpm` and fixed HR bins with ACSM Karvonen `%HRR` zones (`<40%` Light, `40–59%` Moderate, `>=60%` Vigorous) using Tanaka (`208 - 0.7 * age`) and synced `daily_wellness_summaries.resting_hr` fallbacks; compute concrete Scott et al. (2021) `0.4 g/kg` bedtime recovery carb gram estimates.
4. **Modality-Aware Risk Context & Paired Session Detection**: Tailor retrospective glycemic risk profiles and next-session preparation notes by modality and diabetes regimen with explicit non-diagnostic disclaimers; detect back-to-back sessions separated by `<= 60 min` (e.g., `resistance_before_aerobic`, Yardley et al., 2012) across single-activity and daily views.
5. **Generic Activity UI, Filtering & 2-Click Modality Overrides**: Expose canonical `/api/activities/...` routes alongside `/api/walks/...` aliases, add `POST /api/activities/{id}/modality`, adopt generic **Activity** copy across frontend navigation/views, add sport & modality filter chips, and increment `ANALYTICS_VERSION` to `"2026-11-29-v4"` with settings-aware cache invalidation.

---

## Technical Context

**Language/Version**: Python 3.12+ (backend, managed via `uv`), JavaScript / React 19 + Vite (frontend)  
**Primary Dependencies**: FastAPI, SQLite / PostgreSQL adapter (`backend/analytics/db.py`), `garminconnect` (mocked in tests), React 19, Recharts, Leaflet  
**Storage**: SQLite (`backend/analytics.sqlite3`) / PostgreSQL (`ANALYTICS_DB_URL`) + per-user filesystem directories (`{DATA_DIR}/{user_sub}/{YYYY-MM-DD}/{activity_id}/` containing `.fit`, `.csv`, `.gpx`, `meta.json`)  
**Testing**: `uv run pytest -v` (backend unit & integration tests with mocked external providers), `npm --prefix frontend run build` (frontend Vite production build)  
**Target Platform**: Linux container (Docker / Google Cloud Run) & Windows/macOS local development  
**Project Type**: Full-stack web application (`backend/` FastAPI service + `frontend/` React SPA)  
**Performance Goals**: Single-activity recomputation on settings/modality change `< 2 s` (`SC-003`); library listing with sport/modality filter `< 200 ms` from cached `walk_analytics` rows  
**Constraints**: Zero new heavy binary FIT dependencies; canonical `mmol/L` storage and UTC ISO-8601 timestamps; strict `user_sub` tenant isolation; 100% backward compatibility for legacy walk UUIDs, `/api/walks/*` routes, and existing public share tokens (`SC-004`)  
**Scale/Scope**: Single-user to multi-tenant personal health platform (tens to thousands of multi-sport activities per user, 15-min intraday epochs across 90-day windows)

---

## Constitution Check

*GATE: Evaluated before Phase 0 research and re-checked after Phase 1 design against `.specify/memory/constitution.md` (v1.3.0).*

| Principle | Pre-Research Gate | Post-Design Re-Check | Verification Notes |
| :--- | :--- | :--- | :--- |
| **I. Clinical & Metabolic Accuracy** | PASS | PASS | Preserves canonical `mmol/L` storage, ATTD thresholds, DIA/IOB models, and explicit missing-HR / non-GPS handling without fabricating distance or interpolating sensor gaps. |
| **II. Data Privacy, Security & Tenant Isolation** | PASS | PASS | New `user_settings` fields (`age`, `max_hr`, `resting_hr`, `weight_kg`) and modality overrides are strictly scoped to `user_sub`; public share links remain scoped read-only without leaking tenant directories; no PII/real FIT/CSV committed. |
| **III. Deterministic & Versioned Analytics** | PASS | PASS | `ANALYTICS_VERSION` bumped to `"2026-11-29-v4"`; `walk_source_hash` and `daily_source_hash` incorporate physiological settings, wellness resting HR, `meta.json` modality overrides, and same-day sibling activity windows; `ETag` and `Cache-Control` preserved. |
| **IV. Test-Verified Quality & External Mocking (NON-NEGOTIABLE)** | PASS | PASS | Plan adds dedicated mocked pytest suites (`test_multi_sport_parsing.py`, `test_indoor_hrr_analytics.py`, `test_modality_paired_sessions.py`) covering binary FIT fixtures, Garmin multi-sport sync mocks, `%HRR`, indoor fallback, paired sessions, and backward compatibility; verified via `uv run pytest -v` and `npm --prefix frontend run build`. |
| **V. Discrete Scope, Branch & Pull Request Discipline (NON-NEGOTIABLE)** | PASS | PASS | Dedicated feature branch `005-multi-sport-exercise` branched from `main`; scoped strictly to `spec.md` FR-001–FR-013 (unrelated future analytics such as GRI/TiTR/GMI stay out of scope for subsequent features); will merge via PR. |
| **VI. Direct Provider Integration & Multi-Modal Telemetry (USP)** | PASS | PASS | Unlocks direct Garmin Connect multi-sport activity sync & auto-fetch (not restricted to walks/hikes) while normalizing heterogeneous FIT/Garmin sport metadata into a provider-agnostic Activity domain model. |
| **VII. Evidence-Based Design & Scientific Literature Review (NON-NEGOTIABLE)** | PASS | PASS | Phase 0 `research.md` cites verified DOIs/PMIDs from `references.md` (Riddell 2017/2023, Tanaka 2001, Yardley 2012, Parent 2024, Scott 2021, Kanaley 2022, Zaharieva 2020, Bergford 2023, Bisno 2026, Bowler 2023) and explicitly documents all heuristic approximations and non-diagnostic disclaimers. |

**Gate Result**: **ALL 7 PRINCIPLES PASS** (zero violations; Complexity Tracking table empty).

---

## Project Structure

### Documentation (this feature)

```text
specs/005-multi-sport-exercise/
├── plan.md                      # This file (/speckit-plan output)
├── research.md                  # Phase 0 clinical & technical decisions with DOIs/PMIDs
├── data-model.md                # Phase 1 entities, DB migrations, validation, cache rules
├── quickstart.md                # Phase 1 end-to-end validation scenarios & quality gates
├── contracts/
│   └── api-contracts.md         # Phase 1 canonical /api/activities + /api/walks aliases & UI contracts
└── tasks.md                     # Phase 2 output (/speckit-tasks — NOT created by /speckit-plan)
```

### Source Code (repository root)

```text
backend/
├── main.py                                      # Canonical /api/activities/* routes (+ /api/walks/* aliases), modality override endpoint, settings validation, multi-sport Garmin sync
├── telemetry/
│   ├── __init__.py                              # Export activity_types helpers
│   ├── activity_types.py                        # NEW: FIT sport/sub-sport enums, Garmin typeKey normalizer, indoor detection, modality classifier
│   ├── walk_parsers.py                          # Extended binary FIT parser (session 18, sport 12, lap 19, record 20 cadence/power/speed/temp)
│   └── sync_service.py                          # Multi-sport Garmin import/auto-fetch, enriched meta.json & linked activity windows (sport_type, modality, end_time)
├── analytics/
│   ├── db.py                                    # ANALYTICS_VERSION bump ("2026-11-29-v4"), additive migrations for walk_analytics & user_settings, wellness resting_hr lookup
│   ├── service.py                               # Settings/sibling-aware cache fingerprinting (walk_source_hash, daily_source_hash), filtered activity listing
│   └── models/
│       ├── walk_exercise.py                     # Personalized %HRR zones, indoor time-indexed stress/insulin analytics, telemetrySummary, modality-aware riskProfile & paired session helper
│       └── daily_correlation.py                 # Daily paired_sessions detection & linked activity sport/modality metadata
└── tests/
    ├── test_multi_sport_parsing.py              # NEW: FIT session/sport/lap/power/cadence parsing, Garmin multi-sport sync & deduplication, legacy walk defaults
    ├── test_indoor_hrr_analytics.py             # NEW: Zero-distance indoor analytics, time-axis series, %HRR zones, Tanaka/wellness fallback, weight_kg & settings validation/invalidation
    └── test_modality_paired_sessions.py         # NEW: Modality classification & override, modality-aware risk profiles, <=60m paired session order detection, backward-compatible aliases & share links

frontend/
└── src/
    ├── App.jsx                                  # Generic Activity tab/header copy, /api/activities integration
    ├── utils/
    │   └── activityTypes.js                     # NEW: Sport icons/labels, modality badge styles, cadence/pace/power formatters
    └── components/
        ├── WalkList.jsx                         # Sport & modality filter chips, sport/modality/indoor badges, sport-aware summary metric pills
        ├── WalkAnalysisView.jsx                 # Time-axis vs distance-axis switching, graceful indoor map/weather omission, %HRR zone display, 2-click modality override, paired-session & modality risk cards
        ├── DailyAggregateView.jsx               # Sport/modality badges on daily linked activities + paired session sequence callout
        ├── UploadForm.jsx                       # Generic "Add Activity / Import" copy, multi-sport Garmin selector with sport badges, FIT sport preview
        └── UserSettings.jsx                     # Physiological Profile inputs (age, max_hr, resting_hr, weight_kg) with range validation & updated Garmin sync copy
```

**Structure Decision**: Preserve Walkies' existing two-tier web application layout (`backend/` FastAPI + `frontend/` React/Vite), introducing only two small, cohesive helper modules (`backend/telemetry/activity_types.py` and `frontend/src/utils/activityTypes.js`) rather than renaming existing modules or database tables, minimizing merge friction and preserving 100% backward compatibility.

---

## Complexity Tracking

*No Constitution violations; no complexity exceptions required.*
