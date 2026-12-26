# AGENTS.md

This document provides system guidelines, architecture overview, testing conventions, and development practices for AI agents working on Walkies.

---

## 1. Project Overview & Clinical Context

**Walkies** is an open-source web application designed for individuals with diabetes across all regimens (Closed-Loop AID Pump such as MiniMed 780G / Tandem Control-IQ, Standard Insulin Pump, Multiple Daily Injections / MDI, and Non-Insulin / Lifestyle therapy, as well as Non-Diabetic CGM users) and Garmin wearable users across all recorded exercise activities (walking, hiking, running, cycling, strength/resistance, HIIT, swimming, rowing, yoga, and indoor non-GPS workouts). The platform correlates both recorded multi-sport activities and 24-hour / multi-day Garmin intraday step and activity epochs (`15-minute` buckets) with physiological and glycemic signals (continuous blood glucose from Medtronic CareLink, Dexcom Share/Clarity, and Tandem t:connect, basal deliveries, bolus timing, closed-loop automation, and insulin-on-board).

### Clinical & Metabolic Parameters
- **Glucose Display Units**: Configurable per user (`mmol/L` default or `mg/dL`, `1 mmol/L = 18.0182 mg/dL`); canonical backend storage and analytics use `mmol/L`.
- **Target Range (default)**: 4.0 – 8.0 mmol/L (72 – 144 mg/dL), customizable per user
- **Hypoglycemia Threshold (default)**: ≤ 3.9 mmol/L (70 mg/dL), customizable per user (ATTD consensus: ≥15 consecutive minutes for sustained episode counting)
- **Hyperglycemia Threshold (default)**: ≥ 12.9 mmol/L (232 mg/dL), customizable per user
- **Standard Carb Ratio (default)**: 5 g/U
- **Insulin Sensitivity (ISF default)**: 2.0 mmol/L per U (36 mg/dL per U)
- **Insulin Decay (DIA)**: ~4 hours (peak action ~75 min for rapid-acting analogs)
- **Closed-Loop / SmartGuard**: Detects pump suspend/resume states (`PLGM_PREDICTED_LOW_SG`, `NORMAL_PUMPING`, Control-IQ exercise/suspend, manual suspend) and calculates exercise hypo risk.

---

## 2. Repository Structure

```
walkies/
├── backend/
│   ├── main.py                      # FastAPI application: auth, routers, API endpoints, upload handlers
│   ├── pyproject.toml               # Python project configuration and dependencies managed via uv
│   ├── uv.lock                      # uv lockfile
│   ├── Dockerfile                   # Container definition for backend deployment
│   ├── carelink_client2.py          # Standalone client for Medtronic Carelink data
│   ├── telemetry/                   # Modular provider plugins, normalizers & clients
│   │   ├── __init__.py              # Public exports for telemetry ingestion, registry & unit conversion
│   │   ├── activity_types.py        # Multi-sport FIT/Garmin normalizers, indoor detection & modality classifier
│   │   ├── common.py                # Canonical mmol/L <-> mg/dL conversion & UTC timestamp helpers
│   │   ├── walk_parsers.py          # Binary FIT (record/session/sport/lap), GPX track, and CareLink CSV parsers
│   │   ├── sync_service.py          # Garmin MFA auth state, walk import, and CGM walk overlay sync
│   │   ├── providers/               # Uniform ProviderAdapter plugin architecture
│   │   │   ├── __init__.py          # default_registry registering garmin, carelink, dexcom, tandem
│   │   │   ├── base.py              # ProviderAdapter ABC, ProviderManifest, ProviderContext, SyncResult, typed exceptions
│   │   │   ├── registry.py          # ProviderRegistry & registry-backed CSV auto-detection
│   │   │   ├── router.py            # Generic FastAPI router (/api/providers, /{id}/{connect,sync,disconnect})
│   │   │   ├── garmin/              # Garmin Connect adapter (client.py, epochs.py, adapter.py)
│   │   │   ├── carelink/            # Medtronic CareLink adapter (client.py, normalizer.py, adapter.py)
│   │   │   ├── dexcom/              # Dexcom Share / Clarity adapter (client.py, adapter.py)
│   │   │   └── tandem/              # Tandem t:connect CSV adapter (parser.py, adapter.py)
│   │   ├── garmin_epochs.py         # Backward-compatible re-export shim -> providers/garmin/epochs.py
│   │   ├── carelink_normalizer.py   # Backward-compatible re-export shim -> providers/carelink/normalizer.py
│   │   ├── dexcom_client.py         # Backward-compatible re-export shim -> providers/dexcom/client.py
│   │   └── tandem_parser.py         # Backward-compatible re-export shim -> providers/tandem/parser.py & registry
│   ├── analytics/                   # Modular analytics engine & persistence
│   │   ├── __init__.py              # Public exports for analytics helpers
│   │   ├── db.py                    # SQLite/PostgreSQL database engine, migrations, system logs, settings
│   │   ├── migrate.py               # UUID migration & DB schema upgrades
│   │   ├── service.py               # Cache management & analytics recomputation orchestration
│   │   └── models/                  # Analytics computation modules
│   │       ├── daily_correlation.py # 24h & multi-day epochal step & CGM correlation engine
│   │       ├── weather_routes.py    # Open-Meteo weather effort & GPS route fingerprinting/clustering
│   │       └── walk_exercise.py     # Walk-level glucose phases, HR decoupling, IOB & exercise risk
│   ├── sources_review/              # Research & PubMed literature digest tools
│   │   ├── literature.py            # Academic literature parsing and DOI resolver
│   │   └── sources_review.py        # Scientific literature reviewer CLI & digest builder
│   ├── data/                        # Local data root (gitignored)
│   │   └── {user_sub}/              # Per-user isolated directory
│   │       └── {YYYY-MM-DD}/        # Walk date directory
│   │           └── {walk_id}/       # UUID-named walk directory containing FIT, CSV, GPX, and meta.json
│   └── tests/                       # Pytest test suite
│       ├── conftest.py              # Pytest fixtures and mock setup
│       ├── test_account_deletion.py
│       ├── test_carelink_sync.py
│       ├── test_ci_workflow_config.py
│       ├── test_daily_correlation.py
│       ├── test_exercise_risk.py
│       ├── test_garmin_auto_fetch.py
│       ├── test_garmin_sync.py
│       ├── test_glucose_units_settings.py
│       ├── test_logging.py
│       ├── test_multi_provider_ingest.py
│       ├── test_rate_walk.py
│       ├── test_rename_walk.py
│       ├── test_scoped_system_logs.py
│       ├── test_settings.py
│       ├── test_sources_review.py
│       └── test_walk_uuid_migration.py
├── frontend/
│   ├── package.json                 # Node dependencies (React 19, Vite, Leaflet, Recharts)
│   ├── vite.config.js               # Vite config with API reverse proxy (/api -> :8000)
│   ├── index.html                   # Single-page application entry point
│   ├── src/
│   │   ├── main.jsx                 # React root renderer
│   │   ├── App.jsx                  # Main dashboard, tab navigation, auth state management
│   │   ├── utils/
│   │   │   └── glucoseUnits.js      # Frontend mmol/L <-> mg/dL conversion & formatting utilities
│   │   ├── components/              # Modular UI components
│   │   │   ├── WalkAnalysisView.jsx # Comprehensive walk analysis & multi-panel charts
│   │   │   ├── DailyAggregateView.jsx # 24h & multi-day epochal step/activity & CGM correlation dashboard
│   │   │   ├── GarminSyncModal.jsx  # Garmin Connect direct sync with MFA & 7–30 day lookback support
│   │   │   ├── CarelinkSyncModal.jsx# Carelink sync token management
│   │   │   ├── DexcomSyncModal.jsx  # Dexcom Share cloud sync & multi-provider CSV import modal
│   │   │   ├── UserSettings.jsx     # Diabetes regimen, glucose unit, sync & user settings manager
│   │   │   ├── SystemLogsSection.jsx# Real-time event and error logs viewer
│   │   │   ├── UploadForm.jsx       # Multi-file walk & standalone telemetry CSV upload interface
│   │   │   └── WalkList.jsx         # Walk library, search, filtering, and summary cards
│   │   └── styles/                  # Clean modern CSS stylesheets
├── .github/
│   └── workflows/                   # CI/CD workflows for frontend & backend testing and deployment
├── features.md                      # Feature backlog and acceptance criteria
├── CLAUDE.md                        # Claude assistant guidelines
└── AGENTS.md                        # AI agent documentation and architecture guide (this file)
```

---

## 3. Tooling & Execution Environment

### Python Environment (`uv`)
This project uses **`uv`** as the Python package manager and runner. Always execute Python tasks and tests with `uv` or through the active virtual environment (`.venv`).

- **Install Dependencies**:
  ```bash
  uv sync
  ```
- **Run Backend Test Suite**:
  ```bash
  # From backend/ directory
  uv run pytest -v
  # Or directly invoking pytest in .venv
  .venv/bin/pytest -v         # Linux/macOS
  .venv\Scripts\pytest -v     # Windows
  ```
- **Run a Specific Test File**:
  ```bash
  uv run pytest tests/test_rate_walk.py -v
  ```
- **Run Backend Server**:
  ```bash
  uv run uvicorn main:app --host 0.0.0.0 --port 8000 --reload
  ```

### Frontend Environment (`npm` & `vite`)
- **Install Dependencies**:
  ```bash
  npm --prefix frontend install
  ```
- **Start Dev Server**:
  ```bash
  npm --prefix frontend run dev
  ```
- **Build Production Assets**:
  ```bash
  npm --prefix frontend run build
  ```

### Unified Task Runner (`Taskfile` / `task`)
If `task` is installed:
- `task dev`: Runs backend (:8000) and frontend (:5173) in parallel.
- `task test`: Runs backend test suite via `uv run pytest`.
- `task build`: Runs frontend production build.

---

## 4. Key Architectural Patterns

### 1. Identity & Data Isolation
- User authentication uses Google OAuth ID tokens (`Bearer <token>`).
- For local testing, `WALKIES_DEV_BYPASS_AUTH=1` bypasses OAuth and defaults to a dev test user.
- All walk assets live in `{DATA_DIR}/{user_sub}/{YYYY-MM-DD}/{walk_id}/`.
- Walk directories are identified by canonical UUIDs (`meta.json` contains `"id": "<uuid>"`, `"name"`, `"date"`, `"legacy_id"`, and file metadata).

### 2. Analytics Engine & Caching
- Analytics calculations (walk distance, duration, HR decoupling, BG drop rate, Time In Range, SmartGuard events, IOB proxies, and 24-hour / multi-day epochal step-glycemic correlation) are computed deterministically.
- Computed analytics are cached in `walk_analytics` and `daily_analytics` tables in an SQLite database (or Postgres in cloud environments via `ANALYTICS_DB_URL`).
- Versioning is enforced with `ANALYTICS_VERSION`. When the version increments, user glycemic thresholds change, or source files/telemetry rows change (validated by source hashing), analytics are automatically recomputed.
- Read operations send HTTP `ETag` and `Cache-Control` headers.

### 3. Sharing Links (Public Access)
- Authenticated users can generate shareable public links for individual walks (`share_type='walk'`), single-day summaries (`share_type='daily'`), and multi-day aggregate ranges (`share_type='range'`) via the `share_links` table.
- Public share tokens allow unauthenticated users to view read-only analysis without leaking user directories or other dates/walks.
- Tokens can be revoked by the owner at any time.

### 4. Logging & Diagnostics
- Application events, sync results, and errors are captured via `WalkiesDBLogHandler` (with `logger.setLevel(LOG_LEVEL)` on `"walkies"`) and stored in the database (`system_logs` table).
- **Role-Based Log Isolation (`003-scoped-system-logs`)**:
  - `user_settings.is_admin` (`0` default, `1` admin; non-admin callers cannot self-promote via API) governs log access. In dev mode (`WALKIES_DEV_BYPASS_AUTH=1`), set `WALKIES_DEV_ADMIN=1` to test administrator views.
  - Standard users strictly query/clear only their own logs (`user_sub = ?`; `user_sub IS NULL` platform logs are admin-only). Always pass `extra={"user_sub": user_sub}` (or include `user sub: {user_sub}`) on user-triggered logger calls so entries remain visible to the owning user.
  - Administrators can view/clear all logs, filter by `target_user_sub` (including `"system"` for `user_sub IS NULL`), and cross-user admin queries/clears emit audit events.
- The frontend exposes a role-aware **System Logs** dashboard (`My Diagnostic Logs` vs. `Admin Diagnostic Console`).

### 5. On-Demand Historical Garmin Auto-Fetch (`002-auto-fetch-garmin-history`)
- `GET /api/daily/{date}/analysis` and `GET /api/daily/range` return `garmin_sync_status` (`connected`, `auto_fetch_enabled`, `missing_dates`, `in_progress_dates`).
- `POST /api/garmin/auto-fetch` and `GET /api/garmin/coverage` use `provider_sync_coverage` for negative caching (`synced`, `empty`, `error`, `unavailable`), per-date `InFlightFetchGuard` deduplication, configurable `auto_fetch_garmin` / `max_auto_fetch_days` (1–90, default 30), and 5-minute cooldown backoff on `401`/`429`/transient errors (never negative-caching errors as `"empty"`).
- Always use relative dates (`datetime.now(timezone.utc).date() - timedelta(...)`) in tests that exercise lookback windows.

### 6. Multi-Sport Activity Model, Indoor Analytics & Personalized `%HRR` (`005-multi-sport-exercise`)
- **Activity Domain & Aliases**: Canonical `/api/activities/*` routes share handlers with backward-compatible `/api/walks/*` aliases (including `POST /api/activities/{id}/modality` for 2-click modality overrides and `?sport_type=` / `?modality=` library filtering). Legacy walk directories lacking `sport_type` default to `walking` / `aerobic` (`is_indoor=False`).
- **Binary FIT & Modality Classifier**: `walk_parsers.py` extracts FIT `session` (18), `sport` (12), `lap` (19), and `record` (20: cadence, power, speed, temperature) messages; `activity_types.py` classifies activities into `aerobic`, `interval`, `resistance`, or `mixed` (with IHE burst/lap promotion) and detects indoor/non-GPS workouts.
- **Indoor Time-Axis & `%HRR` Zones**: Non-GPS workouts fall back to `xAxisMode="time"` (`elapsed_min`), power or HR-drift decoupling, and time-indexed insulin potentiation. `user_settings` stores optional `age`, `max_hr`, `resting_hr`, and `weight_kg` (validated `max_hr - resting_hr >= 20`) to compute ACSM Karvonen `%HRR` zones (with Tanaka `208 - 0.7 * age` and `daily_wellness_summaries.resting_hr` fallbacks) and Scott et al. (2021) `0.4 g/kg` bedtime recovery carbs.
- **Paired Session Detection & Cache Version**: Same-day consecutive activities within `<=60 min` emit `pairedSessions` / `paired_sessions` (e.g., `resistance_before_aerobic`, Yardley et al. 2012). `ANALYTICS_VERSION` is `"2026-11-29-v4"` with settings- and sibling-aware cache fingerprinting.

### 7. Dual-Mode Exercise & Lifestyle UI Shell (`006-dual-mode-ui-redesign`)
- **Mode Separation**: Sticky `Walkies` header features a top-level **Mode Switcher** (`Exercise` | `Lifestyle`, persisted via `localStorage['walkies.appMode']` and mirrored to `data-mode`) with emerald vs. indigo mode accents and mode-scoped sub-navigation (`Exercise`: `Activities` | `Routes` + `+ Add Activity`; `Lifestyle`: `Daily Timeline` | `Multi-Day Trends` + `+ Import CGM CSV`).
- **Clinical-Athletic Light + Dark Theme**: Semantic CSS variables (`[data-theme="light" | "dark"]`, pre-paint init in `frontend/index.html`), `Inter` + `JetBrains Mono` (`tabular-nums`), `lucide-react` icons (`SportIcon.jsx`), and `useChartTheme()` in `ThemeContext.jsx` for dark-mode-safe Recharts.
- **Drawers, Popovers & Non-Blocking UX**: `SyncDrawer.jsx`, mode-scoped `ImportDrawer.jsx`, compact `SharePopover.jsx`, and `ToastContext.jsx` + `ConfirmContext.jsx` replace legacy inline sync/share panels and all native `window.alert()` / `window.confirm()` dialogs while keeping public `?share=` links strictly read-only.

### 8. Modular Provider Integration Architecture (`007-modular-provider-architecture`)
- **Uniform Adapter Contract (`backend/telemetry/providers/`)**: Every integration lives under `backend/telemetry/providers/<id>/` and subclasses `ProviderAdapter` (`base.py`) with a declarative `ProviderManifest` (`id`, `display_name`, `category`, `auth_flow`, `capabilities`, `regions`, `csv_format_label`, `token_dir_name`).
- **Normalized Persistence & Generic Router**: `provider_connections` in `db.py` tracks per-tenant `(user_sub, provider_id)` status (`disconnected` | `connected` | `expired`), `account_label`, `config_json`, `last_sync_at`, `session_expired_at`, and `error_message`, while `router.py` exposes `GET /api/providers` and `POST /api/providers/{id}/{connect,sync,disconnect}` with uniform `401` expiry detection and legacy `/api/garmin/*`, `/api/carelink/*`, `/api/dexcom/*` facades preserved in `main.py`.
- **Manifest-Driven Frontend**: `App.jsx`, `SyncDrawer.jsx`, `UserSettings.jsx` (unified **Integrations** tab via `ProviderIntegrationCard.jsx`), and `UploadForm.jsx` render dynamically from `GET /api/providers`.
- **3 Steps to Add a New Provider** (zero edits to `main.py`, `db.py`, `router.py`, or frontend shell):
  1. Create `backend/telemetry/providers/<new_id>/` with `client.py`/`parser.py` and `adapter.py` subclassing `ProviderAdapter`.
  2. Register `NewProviderAdapter()` on `default_registry` in `backend/telemetry/providers/__init__.py`.
  3. Add unit tests with mocked upstream I/O under `backend/tests/`.

### 9. Mobile Food Logging, Prior Food Recall & Hybrid Lookup (`008-mobile-food-logging`)
- **Persistence & Router (`db.py`, `backend/telemetry/food_lookup.py`, `backend/telemetry/food_router.py`)**: `food_entries` table stores tenant-isolated entries (time, description, amount/unit, optional carbs/macros, `meal_context`, `location_label`, optional GPS `latitude`/`longitude`, notes) with cleanup in `delete_user_data()`. Exposes `/api/food/entries`, `/api/food/recent` (frequency + recency ranked prior foods and recent locations), `/api/food/lookup` (personal prior recall → built-in everyday/fueling catalog → live Open Food Facts with offline fallback), and `/api/food/reverse-geocode` (Nominatim with coordinate fallback).
- **Timeline & Privacy**: `GET /api/daily/{date}/analysis` attaches `food_entries` for subtle orange markers and a Logged Food summary in `DailyAggregateView.jsx` without altering pump/CGM clinical metrics; public daily shares strip `latitude`, `longitude`, and `location_label`.
- **Mobile-First UI & PWA**: `MobileBottomNav.jsx` (`<= 768px` fixed bottom bar), `FoodLogView.jsx` (hybrid search, 1-tap quick recall chips, `0.5×`–`2×` portion scaling, time chips, GPS + recent location chips, `/?view=food` shortcut), and `frontend/public/manifest.json`.

---

## 5. Workflow, Branching & Scope Discipline

### 1. Keep Work Discrete (Avoid Enormous PRs)
- **Branch-per-feature**: Always work on a dedicated, short-lived branch for each feature, fix, or chore (e.g., `feat/carb-markers`, `fix/fit-parser-offset`, `refactor/share-token-cleanup`). Never accumulate unrelated changes directly on `main`.
- **Strict Scope Boundaries**: Strongly avoid **feature creep**. Implement only what is explicitly requested or documented for the current task. Do not bundle opportunistic refactors or unrelated changes into the same branch/PR.
- **Atomic Commits & Discrete PRs**: Keep PRs small, focused, and easily reviewable. If a new idea or improvement is noticed during implementation, add it to `features.md` or a new task rather than expanding the active branch.

---

## 6. Testing & Quality Guidelines

1. **Always Verify Tests**: Before committing or pushing code, run the entire test suite using `uv run pytest -v` from `backend/`. Ensure all tests pass.
2. **Mocking External APIs**: External services (Garmin Connect, Medtronic Carelink, Google Auth) must always be mocked in unit tests (see `test_garmin_sync.py` and `test_carelink_sync.py`).
3. **Code Linting & Pre-Commit (`004-ci-test-workflow`)**: Run `uv run --project backend --group dev ruff check backend/` and `npm --prefix frontend run lint` (or `task lint` / `task lint:fix`). Install local auto-linting hooks via `uv run --project backend --group dev pre-commit install` (`.pre-commit-config.yaml`).
4. **CI & Parked Deployment**: `.github/workflows/ci.yml` runs parallel `Backend Tests`, `Frontend Build`, and `Code Lint` checks on PRs to `main`, pushes to `main`, and `workflow_dispatch`. Production deployment is parked at `.github/workflows/deploy.yml.disabled` until feature complete.
5. **Frontend Build Verification**: Run `npm --prefix frontend run build` to ensure JSX and asset compilation succeed without syntax or packaging errors.
6. **Data Privacy**: Never commit sensitive user files, actual Carelink CSVs with PII, Garmin login credentials, or OAuth client secrets to the Git repository.
