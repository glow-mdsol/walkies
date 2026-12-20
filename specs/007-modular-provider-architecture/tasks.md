# Tasks: Modular Provider Integration Architecture

**Input**: Design documents from `/specs/007-modular-provider-architecture/`  
**Prerequisites**: `plan.md`, `spec.md`, `research.md`, `data-model.md`, `contracts/provider-contracts.md`, `quickstart.md`

**Verification Gates**: `uv run --directory backend pytest -v`, `uv run --project backend --group dev ruff check backend/`, `npm --prefix frontend run lint`, and `npm --prefix frontend run build`.

## Format: `[ID] [P?] [Story] Description`

---

## Phase 1: Foundational — Persistence & Core Provider Contract

**Purpose**: Establish `provider_connections` persistence in `db.py` and the core `ProviderAdapter` / `ProviderRegistry` abstractions.

- [x] T001 Add `provider_connections` table, CRUD helpers (`get_provider_connection`, `list_provider_connections`, `upsert_provider_connection`, `mark_provider_connection_expired`, `clear_provider_connection`), legacy `user_settings` backfill projection, `delete_user_data` cleanup, and dynamic `source_provider` validation in `backend/analytics/db.py` (and export via `backend/analytics/__init__.py`)
- [x] T002 [P] Create `backend/telemetry/providers/base.py` defining `ProviderManifest`, `ProviderContext`, `ProviderStatus`, `SyncResult`, `CsvImportResult`, typed exceptions (`ProviderConfigError`, `ProviderAuthError`, `ProviderRateLimitError`, `ProviderUpstreamError`), shared tokenstore/expiry-marker helpers, and `ProviderAdapter` ABC
- [x] T003 Create `backend/telemetry/providers/registry.py` implementing `ProviderRegistry` (`register`, `unregister`, `get`, `list_all`, `list_by_capability`, `is_registered`, and registry-driven `detect_and_parse_csv`)

**Checkpoint**: Core provider abstraction and normalized DB persistence are ready for adapters.

---

## Phase 2: User Story 1 & User Story 2 — Uniform Provider Packages (`garmin`, `carelink`, `dexcom`, `tandem`) (Priority: P1)

**Goal**: Migrate all four existing providers into `backend/telemetry/providers/<id>/` with uniform `ProviderAdapter` implementations, unified `401` session-expiry tracking, token cleanup, and thin backward-compatible re-export shims.

- [x] T004 [P] [US1] Create `backend/telemetry/providers/garmin/` (`__init__.py`, `epochs.py`, `client.py`, `adapter.py`) implementing `GarminProviderAdapter` (credentials+MFA connect, stale token cleanup, `sync`, `list_activities`, `import_activity`, `disconnect`, `get_status` with `.session_expired` + `oauth2_token.json` checks) and convert `backend/telemetry/garmin_epochs.py` into a backward-compatible re-export shim
- [x] T005 [P] [US1] Create `backend/telemetry/providers/carelink/` (`__init__.py`, `client.py`, `normalizer.py`, `adapter.py`) implementing `CareLinkProviderAdapter` (token_upload connect, `sync` with `401` expiry persistence, `disconnect` with `.carelink/` cleanup, `detect_csv`, `parse_csv`, `get_status`) and convert `backend/carelink_client2.py` and `backend/telemetry/carelink_normalizer.py` into backward-compatible shims
- [x] T006 [P] [US1] Create `backend/telemetry/providers/dexcom/` (`__init__.py`, `client.py`, `adapter.py`) implementing `DexcomProviderAdapter` (credentials_region connect, `sync` with `401` expiry persistence, `disconnect` with `.dexcom/` cleanup, `detect_csv`, `parse_csv`, `get_status`) and convert `backend/telemetry/dexcom_client.py` into a backward-compatible shim
- [x] T007 [P] [US1] Create `backend/telemetry/providers/tandem/` (`__init__.py`, `parser.py`, `adapter.py`) implementing `TandemProviderAdapter` (`csv_only`, `detect_csv`, `parse_csv`) and convert `backend/telemetry/tandem_parser.py` into a backward-compatible shim delegating `detect_and_parse_telemetry_csv` to `ProviderRegistry`
- [x] T008 [US1] Create `backend/telemetry/providers/__init__.py` instantiating `default_registry` with `garmin`, `carelink`, `dexcom`, and `tandem`, and export registry/base types in `backend/telemetry/__init__.py`

**Checkpoint**: All 4 providers share one identical directory & adapter contract with zero broken legacy imports.

---

## Phase 3: User Story 1 & User Story 4 — Generic Provider Router & Slimmed `main.py` Facades (Priority: P1)

**Goal**: Expose `/api/providers` and `/api/providers/{id}/{connect,sync,disconnect}` via `router.py`, and refactor `backend/main.py` provider routes into thin backward-compatible facades delegating to `default_registry`.

- [x] T009 [US1] Create `backend/telemetry/providers/router.py` exposing `build_providers_router(require_user, build_context)` with `GET /api/providers`, `POST /api/providers/{provider_id}/connect` (supporting both JSON and multipart `file`), `POST /api/providers/{provider_id}/sync`, and `POST /api/providers/{provider_id}/disconnect` with uniform `400`/`401`/`404`/`429`/`502`/`504` exception mapping and `provider_connections` persistence
- [x] T010 [US4] Mount the providers router in `backend/main.py`, build `_build_provider_context(user_sub)`, and refactor legacy routes (`/api/garmin/*`, `/api/carelink/*`, `/api/dexcom/*`, `/api/telemetry/import`) plus `GET/POST /api/user/settings` to delegate cleanly to the registered provider adapters while keeping 100% response compatibility

**Checkpoint**: Generic `/api/providers/*` API is live and all 108 existing backend tests remain green.

---

## Phase 4: User Story 3 — Manifest-Driven Frontend Sync, Settings & Import UI (Priority: P2)

**Goal**: Drive `SyncDrawer`, `UserSettings` (unified **Integrations** tab), top session-expired alerts, and `UploadForm` CSV selector directly from `GET /api/providers`.

- [x] T011 [P] [US3] Create `frontend/src/components/ProviderIntegrationCard.jsx` — reusable manifest-driven Connect / Reconnect / Disconnect card supporting `credentials_mfa`, `token_upload`, `credentials_region`, and `credentials` auth flows, unified `Connected` / `Session Expired` / `Disconnected` badges, and optional extra provider config slot (e.g., Garmin auto-fetch settings)
- [x] T012 [US3] Update `frontend/src/App.jsx` to fetch `GET /api/providers`, replace duplicated per-provider sync handlers with a generic `handleProviderSync(providerId)` + `handleSyncAll()`, render a unified top warning banner for *any* expired provider with 1-click **Reconnect**, and pass `providers` down to `SyncDrawer`, `ImportDrawer`, and `UserSettings`
- [x] T013 [P] [US3] Refactor `frontend/src/components/SyncDrawer.jsx` to render sync-capable providers dynamically from `providers` prop (hiding `csv_only` providers like Tandem, showing uniform `Session Expired` + `Reconnect` across Garmin, CareLink, Dexcom, and any future cloud provider)
- [x] T014 [P] [US3] Refactor `frontend/src/components/UserSettings.jsx` to replace bespoke per-provider tabs with a unified **Integrations** tab rendering `ProviderIntegrationCard` for each cloud provider (preserving `initialTab="garmin"|"carelink"|"dexcom"|"integrations"` deep-linking and Garmin auto-fetch lookback controls)
- [x] T015 [P] [US3] Update `frontend/src/components/ImportDrawer.jsx` and `frontend/src/components/UploadForm.jsx` so the Lifestyle CSV source format dropdown populates dynamically from registered `csv_import` providers (plus `Auto-Detect`)

**Checkpoint**: Frontend is dynamically driven by `GET /api/providers` with uniform expiry & reconnect UX across all providers.

---

## Phase 5: Testing, Verification Gates & Documentation

**Purpose**: Prove zero-touch extensibility with a synthetic plugin test, verify CareLink/Dexcom/Garmin uniform lifecycle, run all CI gates, and document the 3-step provider template.

- [x] T016 [US1] Create `backend/tests/test_provider_architecture.py` covering:
  - `GET /api/providers` returns all 4 default providers with accurate capabilities and tenant-scoped status
  - Synthetic mock `ProviderAdapter` registered at test runtime works end-to-end across `/api/providers`, `/connect`, `/sync`, `/disconnect`, `401` expiry tracking, and `/api/telemetry/import` CSV auto-detection with zero changes to core files
  - CareLink and Dexcom upstream `401` marks `provider_connections.status == "expired"`, returns `401`, and clears back to `"connected"` on reconnect (and deletes token dirs on disconnect)
  - CSV-only provider (`tandem`) rejects `/connect` and `/sync` cleanly with `400`; unknown provider returns `404`
  - Strict tenant isolation between two `user_sub` accounts in `provider_connections`
- [x] T017 Run full backend test suite `uv run --directory backend pytest -v` and confirm 100% pass rate
- [x] T018 Run backend linter `uv run --project backend --group dev ruff check backend/` and fix any issues
- [x] T019 Run frontend linter `npm --prefix frontend run lint` and Vite build `npm --prefix frontend run build` cleanly
- [x] T020 [P] Update `AGENTS.md` and `CLAUDE.md` with the `007-modular-provider-architecture` module layout and 3-step guide for adding future integrations
