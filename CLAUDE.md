# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## About this project

Walkies is an open-source web application for active individuals with diabetes across all regimens (Closed-Loop AID Pump such as MiniMed 780G / Tandem Control-IQ, Standard Pump, Multiple Daily Injections / MDI, and Non-Insulin / Lifestyle therapy, as well as Non-Diabetic CGM users) performing multi-sport exercise (walking, hiking, running, cycling, strength/resistance, HIIT, swimming, rowing, yoga, and indoor non-GPS workouts). The app stores per-activity telemetry files as well as 24-hour Garmin 15-minute intraday step/activity epochs and multi-provider CGM/insulin streams (Medtronic CareLink, Dexcom Share/Clarity, Tandem t:connect), generating both per-activity and 24-hour / multi-day aggregate analyses.

## Commands & Testing

This project uses **`uv`** for Python dependency management and test running.

```bash
# Development & Servers
task dev       # start both servers with auto-reload (backend :8000, frontend :5173)
task           # alias for task dev
task backend   # backend only (uv run uvicorn main:app --reload)
task frontend  # frontend only (npm run dev)
task install   # install all dependencies (uv sync + npm install)
task build     # production build of frontend → frontend/dist/

# Running Tests (Backend)
uv run pytest -v                     # run full pytest test suite
uv run pytest tests/test_rate_walk.py -v  # run single test file

# Frontend Build / Linting
npm --prefix frontend run build      # verify frontend JSX/Vite production build
npm --prefix frontend run lint       # run ESLint on frontend JS/JSX
uv run --project backend --group dev ruff check backend/   # run ruff on backend Python
task lint                            # run both backend and frontend linters
task lint:fix                        # auto-fix backend and frontend lint issues
task pre-commit:install              # install local auto-linting pre-commit hooks
```

CI runs `Backend Tests`, `Frontend Build`, and `Code Lint` in `.github/workflows/ci.yml`; production deployment is parked at `.github/workflows/deploy.yml.disabled` until feature complete.

The Vite proxy forwards `/api` to `:8000`, so no CORS issues in dev.

## Architecture

```
walkies/
├── backend/
│   ├── main.py                # FastAPI app — all API routes, upload & auth middleware
│   ├── pyproject.toml         # UV/Python dependencies
│   ├── uv.lock                # UV lockfile
│   ├── Dockerfile             # Container definition for deployment
│   ├── telemetry/             # Modular provider plugins, activity & CGM/insulin normalizers & clients
│   │   ├── common.py          # Canonical mmol/L <-> mg/dL conversion & UTC timestamp helpers
│   │   ├── walk_parsers.py    # Binary FIT, GPX track, and walk-level CareLink CSV parsers
│   │   ├── sync_service.py    # Garmin MFA auth state, walk import, and CGM walk overlay sync
│   │   ├── providers/         # Uniform ProviderAdapter packages (base, registry, router, garmin/, carelink/, dexcom/, tandem/)
│   │   ├── garmin_epochs.py   # Re-export shim -> providers/garmin/epochs.py
│   │   ├── carelink_normalizer.py # Re-export shim -> providers/carelink/normalizer.py
│   │   ├── dexcom_client.py   # Re-export shim -> providers/dexcom/client.py
│   │   └── tandem_parser.py   # Re-export shim -> providers/tandem/parser.py & ProviderRegistry
│   ├── analytics/             # Analytics engine, DB persistence, caching & migrations
│   │   ├── db.py              # SQLite/PostgreSQL engine (walk_analytics, daily_analytics, activity_epochs, glycemic_events, provider_connections, share_links, user_settings, system_logs)
│   │   ├── migrate.py         # UUID walk ID migration & database schema maintenance
│   │   ├── service.py         # Caching and recomputation orchestration
│   │   └── models/            # Domain models (daily_correlation, weather_routes, walk_exercise)
│   ├── sources_review/        # Academic literature review and research digest tools
│   ├── data/                  # Local data storage (gitignored)
│   │   └── {user_sub}/        # User-isolated data partition
│   │       └── {YYYY-MM-DD}/  # Walk date directory
│   │           └── {walk_id}/ # UUID-named walk directory (contains .fit, .csv, .gpx, meta.json)
│   └── tests/                 # Pytest test suite
└── frontend/
    ├── package.json           # React 19, Vite, Leaflet, Recharts, lucide-react
    ├── vite.config.js         # dev proxy: /api → http://localhost:8000
    └── src/
        ├── App.jsx            # Dual-Mode sticky app shell (Exercise | Lifestyle switcher), Google OAuth & public share routing
        ├── context/           # ThemeContext (Light/Dark + useChartTheme), ToastContext, ConfirmContext
        ├── utils/             # glucoseUnits.js, activityTypes.js
        └── components/        # WalkList, WalkAnalysisView, RouteCompare, DailyAggregateView, SyncDrawer, ImportDrawer, SharePopover, LandingPage, SportIcon, UserSettings, SystemLogsSection, etc.
```

### Key API Routes

| Method | Path | Purpose |
|--------|------|---------|
| GET | `/api/activities` (alias `/api/walks`) | List all activities for authenticated user (supports `?sport_type=` & `?modality=` filters) |
| POST | `/api/activities/upload` (alias `/api/walks/upload`) | Multipart: `date` (YYYY-MM-DD), `name`, `files[]` (.fit, .csv, .gpx); extracts sport/modality/indoor metadata |
| DELETE | `/api/activities/{id}` (alias `/api/walks/{walk_id}`) | Remove an activity folder, metadata, and analytics cache |
| GET | `/api/activities/{id}/analysis-data` (alias `/api/walks/{walk_id}/analysis-data`) | Full computed multi-sport / indoor / `%HRR` analysis payload (cached with ETag) |
| POST | `/api/activities/{id}/rename` (alias `/api/walks/{walk_id}/rename`) | Rename an activity (updates meta.json and analytics DB) |
| POST | `/api/activities/{id}/rate` (alias `/api/walks/{walk_id}/rate`) | Rate an activity 1–5 stars |
| POST | `/api/activities/{id}/modality` (alias `/api/walks/{walk_id}/modality`) | Override physiological modality (`aerobic`, `interval`, `resistance`, `mixed`, or `auto`) and recompute analytics |
| POST | `/api/activities/{id}/share-links` (alias `/api/walks/{walk_id}/share-links`) | Generate public share link for an activity |
| GET | `/api/activities/{id}/share-links` (alias `/api/walks/{walk_id}/share-links`) | List active share links for an activity |
| GET | `/api/daily/{date}/analysis` | 24-hour epochal step/activity, paired sessions (`<=60 min`) & CGM/insulin correlation (cached with ETag) |
| GET | `/api/daily/range` | Multi-day aggregate summary (`start_date`, `end_date` up to 90 days) |
| POST | `/api/daily/share-links` | Generate public share link for a single day (`daily`) or date range (`range`) |
| GET | `/api/daily/share-links` | List active share links for daily/range summaries |
| DELETE | `/api/share-links/{token}` | Revoke a public share link |
| GET | `/api/shared/{token}/analysis` | Public read-only analysis endpoint for activity, daily, or range share links |
| GET/POST | `/api/user/settings` | Get/update user diabetic regimen, glucose unit (`mmol/L`/`mg/dL`), thresholds, physiological profile (`age`, `max_hr`, `resting_hr`, `weight_kg`), `auto_fetch_garmin`, `max_auto_fetch_days`, and read-only `is_admin` role |
| GET | `/api/providers` | List all registered telemetry providers with manifests, capabilities, and tenant-scoped connection/expiry status |
| POST | `/api/providers/{id}/{connect,sync,disconnect}` | Generic provider lifecycle endpoints supporting JSON, multipart token upload, `401` session expiry tracking, and disconnect cleanup |
| POST | `/api/garmin/login` | Legacy facade: authenticate Garmin Connect (supports 2FA / MFA verification) |
| POST | `/api/garmin/sync` | Sync all recorded multi-sport FIT activities and 15-min intraday epochs from Garmin Connect (7-day default or up to 30-day custom range) |
| POST | `/api/garmin/auto-fetch` | On-demand selective historical Garmin epoch + walk fetch with negative caching (`provider_sync_coverage`), in-flight deduplication, and 401/429 cooldown guardrails |
| GET | `/api/garmin/coverage` | Inspect `provider_sync_coverage` status and missing dates for a date range |
| POST | `/api/carelink/upload-token` | Upload CareLink authentication token file |
| POST | `/api/carelink/sync` | Sync 24h CGM and pump events from CareLink into `glycemic_events` and walks |
| POST | `/api/dexcom/login` | Authenticate Dexcom Share (`us` or `ous` region) |
| POST | `/api/dexcom/sync` | Sync CGM readings from Dexcom Share (7-day default or up to 30-day range) |
| POST | `/api/telemetry/import` | Upload & auto-detect Medtronic CareLink, Dexcom Clarity, or Tandem t:connect CSV |
| GET/POST/PUT/DELETE | `/api/food/entries` & `/api/food/entries/{id}` | Mobile food & fueling diary CRUD (time, description, amount/unit, carbs/macros, meal context, location/GPS) |
| GET | `/api/food/recent`, `/api/food/lookup`, `/api/food/reverse-geocode` | Prior-food & location recall, hybrid personal + built-in + Open Food Facts nutrition lookup, and GPS reverse geocoding |
| GET/POST | `/api/system/logs` & `/api/system/logs/clear` | Role-scoped diagnostic logs (strict `user_sub` isolation for standard users; cross-user `target_user_sub`/`all_users` and audit events for `is_admin` users; `WALKIES_DEV_ADMIN=1` in dev mode) |

### File Storage & Isolation
- User-isolated storage: `backend/data/{user_sub}/{YYYY-MM-DD}/{walk_id}/`.
- Canonical ID is a UUID. Backward-compatible lookups match legacy date-slugs via `meta.json` `legacy_id`.

## Data Formats

### Carelink CSV (Medtronic MiniMed 780G)
- 6 header rows to skip: `pd.read_csv(skiprows=6)` or custom line stripper
- Filter rows where `Date` matches `\d{4}/\d{2}/\d{2}`
- Datetime: `Date + ' ' + Time`, format `%Y/%m/%d %H:%M:%S`
- Glucose values are in **mmol/L**
- Detects bolus volumes, carb entries, basal rates, and SmartGuard suspend states (`PLGM_PREDICTED_LOW_SG`, `NORMAL_PUMPING`, etc.)

### Garmin FIT Files
- Use the **custom binary parser** in `backend/main.py`.
- Records use compressed timestamps; seed `last_timestamp` from field 253 in non-compressed messages, then apply 5-bit rollover logic for compressed headers.
- Field mapping: `0`=lat, `1`=lon (sint32 semicircles → degrees via `* 180/2^31`), `3`=heart_rate (uint8), `5`=distance (uint32, cm→m via `/100`), `253`=timestamp (uint32, seconds since 1989-12-31).

### GPX Files
- XML planned or recorded route parsed via `xml.etree.ElementTree`.

## Clinical Context

| Parameter | Value |
|-----------|-------|
| Target glucose range | 4.0–8.0 mmol/L |
| Hypo threshold | ≤ 3.9 mmol/L |
| Hyper threshold | ≥ 12.9 mmol/L |
| Insulin:carb ratio (default) | 5 g/U |
| Sensitivity factor (default) | 2 mmol/L per U |
| DIA (Insulin duration) | ~4 hours (peak action ~75 min for rapid analogs) |

## Workflow, Branching & Scope Discipline (Keep Work Discrete)
- **Branch-per-feature**: Always work on a dedicated, short-lived branch for each task/feature (e.g. `feat/...`, `fix/...`). Never accumulate unrelated changes directly on `main`.
- **Discrete, focused PRs**: Keep pull requests small and tightly scoped to prevent enormous, unreviewable diffs.
- **Strictly avoid feature creep**: Implement only what is explicitly requested for the task at hand. Do not bundle opportunistic refactoring or tangential features into the active branch. Capture additional ideas in `features.md` instead.

## Development & Security Guidelines
- Always verify all unit tests pass with `uv run pytest -v` before committing.
- Authentication uses Google OAuth with bearer tokens. For local development/testing without Google OAuth, set `WALKIES_DEV_BYPASS_AUTH=1`.
- Never commit user credentials, OAuth client secrets, or private medical data files to Git.
