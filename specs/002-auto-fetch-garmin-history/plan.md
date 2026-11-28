# Implementation Plan: Automatic Historical Garmin Data Fetching

**Branch**: `002-auto-fetch-garmin-history` | **Date**: 2026-10-25 | **Spec**: [spec.md](file:///C:/Users/grlow.LAPTOP-FRGT971S/Documents/Projects/walkies/specs/002-auto-fetch-garmin-history/spec.md)

**Input**: Feature specification from `/specs/002-auto-fetch-garmin-history/spec.md`

## Summary

Eliminate manual synchronization friction by automatically detecting and fetching missing historical Garmin data (15-minute wellness epochs, daily wellness summaries, and recorded walking/hiking workouts) on-demand when an authenticated user navigates to historical single-day or multi-day views in the UI.

The technical approach introduces:
1. **Targeted On-Demand Auto-Fetch API (`POST /api/garmin/auto-fetch`)**: Enables selective retrieval of missing dates without re-fetching already cached days, paired with proactive gap detection in daily analysis endpoints.
2. **Persistent Negative Caching & Coverage Index (`provider_sync_coverage`)**: Tracks date synchronization status (`synced`, `empty`, `error`, `unavailable`) with immutability for past dates and cooldown windows for today/yesterday, reducing redundant upstream requests to 0% for unworn/inactive days.
3. **Automatic Workout Ingestion & CGM Correlation**: Detects recorded walks/hikes during the requested historical window, imports FIT files, and immediately attaches aligning continuous glucose monitor (CGM) telemetry.
4. **Non-Blocking UI Coordination & Session Awareness**: Delivers subtle progress feedback in `DailyAggregateView.jsx`, handles expired session tokens gracefully with reconnect prompts, and provides user settings controls.

## Technical Context

**Language/Version**: Python `>=3.12` (managed via `uv`), JavaScript / JSX (ES2022+, React 19)

**Primary Dependencies**:
- **Backend**: `fastapi>=0.115.0`, `uvicorn[standard]>=0.32.0`, `garminconnect>=0.3.11`, `httpx>=0.27.0`, `psycopg[binary]>=3.2.0`, `google-auth[requests]>=2.38.0`, `python-multipart>=0.0.12`
- **Frontend**: `react@^19.0.0`, `vite`, `recharts`, `leaflet` / `react-leaflet`

**Storage**:
- SQLite (`backend/analytics.sqlite3`) for local/development and PostgreSQL (`ANALYTICS_DB_URL`) for cloud deployment via `backend/analytics/adapter.py`
- Dedicated `provider_sync_coverage` table for tracking date coverage and negative caching
- User settings table `user_settings` with `auto_fetch_garmin` and `max_auto_fetch_days`
- Tenant-isolated workout files and provider session tokens under `backend/data/{user_sub}/`

**Testing**:
- `pytest>=8.0.0` executed via `backend\.venv\Scripts\pytest backend/tests -v` with mocked upstream Garmin Connect clients
- Frontend production asset compilation verified via `npm --prefix frontend run build`

**Target Platform**: Containerized web application (Docker / Google Cloud Run + Firebase Hosting or local dev server)

**Project Type**: Full-stack web application (`backend/` FastAPI REST service + `frontend/` React SPA)

**Performance Goals**:
- `<5 seconds` end-to-end load and render time for un-synced historical single-day view (`SC-001`)
- `0%` redundant upstream API calls for previously fetched or confirmed empty historical dates (`SC-002`)
- `>70%` reduction in upstream requests when viewing multi-day ranges with partially cached days (`SC-003`)
- `<3 seconds` error resolution and notification display during upstream outages or session expirations (`SC-005`)

**Constraints**:
- Canonical `mmol/L` storage for all glycemic values and clinical thresholds
- Zero double-counting of steps between 15-minute Garmin epochs and recorded `.fit` walks
- Strict tenant isolation of data and session tokens (`{DATA_DIR}/{user_sub}/.garminconnect`)
- Upstream lookback bounded to a configurable maximum (default 30 days, maximum 90 days)

**Scale/Scope**:
- Single-tenant and multi-tenant deployments; batch auto-fetches bounded to 14 days per request
- Up to 96 intraday epochs per user per day

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

| Principle | Pre-Research Check | Post-Design Check | Notes |
| :--- | :---: | :---: | :--- |
| **I. Clinical & Metabolic Accuracy** | ✅ PASS | ✅ PASS | Preserves canonical `mmol/L` storage, glycemic thresholds, and gap handling; ensures 24–48h delayed exercise correlation is captured accurately. |
| **II. Data Privacy, Security & Tenant Isolation** | ✅ PASS | ✅ PASS | All coverage records and settings are tenant-scoped by `user_sub`; session tokens remain isolated under `{DATA_DIR}/{user_sub}/`; public share links are strictly forbidden from triggering upstream provider syncs (`FR-012`). |
| **III. Deterministic & Versioned Analytics** | ✅ PASS | ✅ PASS | Newly ingested historical epochs and walks automatically invalidate stale caches and trigger deterministic recomputation of `daily_analytics` and `walk_analytics`. |
| **IV. Test-Verified Quality & External Mocking** | ✅ PASS | ✅ PASS | All Garmin API network interactions are mocked in unit tests (`test_garmin_auto_fetch.py`); frontend builds cleanly with `npm --prefix frontend run build`. |
| **V. Discrete Scope & Branch Discipline** | ✅ PASS | ✅ PASS | Strictly bounded to branch `002-auto-fetch-garmin-history` and requirements `FR-001`–`FR-013`. No unrequested opportunistic refactoring. |
| **VI. Direct Provider Integration & Multi-Modal Telemetry (USP)** | ✅ PASS | ✅ PASS | Elevates Walkies' USP by making Garmin integration frictionless and reactive rather than requiring manual user-driven sync batches. |
| **VII. Evidence-Based Design & Scientific Literature Review** | ✅ PASS | ✅ PASS | Grounded in peer-reviewed exercise management consensus (Riddell et al. 2017, Dempsey et al. 2016, ATTD TIR guidelines) on delayed nocturnal hypoglycemia and postprandial activity bouts. |

## Project Structure

### Documentation (this feature)

```text
specs/002-auto-fetch-garmin-history/
├── plan.md              # This implementation plan
├── research.md          # Phase 0 architectural & provider research
├── data-model.md        # Phase 1 database schema & entity specifications
├── quickstart.md        # Phase 1 end-to-end validation & test guide
├── contracts/
│   └── api-contracts.md # Phase 1 REST API & payload contracts
└── tasks.md             # Phase 2 task breakdown (created by /speckit-tasks)
```

### Source Code (repository root)

```text
backend/
├── main.py                          # FastAPI endpoints: /api/garmin/auto-fetch, /api/garmin/coverage, daily sync status extensions
├── telemetry/
│   ├── garmin_epochs.py             # Targeted missing-date resolution & epoch fetcher
│   └── sync_service.py              # Historical workout import & CGM alignment
├── analytics/
│   ├── db.py                        # provider_sync_coverage schema, migrations, CRUD helpers, user_settings additions
│   └── service.py                   # Coverage-aware daily analytics caching & recomputation
└── tests/
    └── test_garmin_auto_fetch.py    # Unit & integration tests for auto-fetch, negative caching, and rate limiting

frontend/
├── src/
│   ├── components/
│   │   ├── DailyAggregateView.jsx   # Gap detection, non-blocking auto-fetch dispatch, and status pill rendering
│   │   └── UserSettings.jsx         # auto_fetch_garmin toggle & lookback configuration
│   └── utils/
│       └── glucoseUnits.js
```

**Structure Decision**: Standard full-stack web application structure (`backend/` FastAPI service + `frontend/` React SPA), matching existing Walkies architecture.

## Complexity Tracking

> **Fill ONLY if Constitution Check has violations that must be justified**

*No violations. All design patterns align with existing architectural principles and repository guidelines.*
