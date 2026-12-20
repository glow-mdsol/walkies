# Feature Specification: Modular Provider Integration Architecture

**Feature Branch**: `007-modular-provider-architecture`  
**Created**: 2026-12-20  
**Status**: Draft  
**Input**: User request: "are the existing integrations modular? for each input (eg garmin, carelink, etc) there should be a common module structure so adding additional interfaces is straight-forward"

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Standardized Provider Adapter Package & Registry (Priority: P1)

As a maintainer adding a new wearable, CGM, or insulin pump integration (e.g., Strava, Apple Health, LibreLinkUp, Nightscout, Omnipod), I want every provider to implement a single common module structure and `ProviderAdapter` contract registered in a central `ProviderRegistry`, so that adding a new data source requires creating one self-contained package under `backend/telemetry/providers/<id>/` and registering it — without modifying core analytics, database schema migrations, or monolithic route handlers.

**Why this priority**: Establishing the canonical `ProviderAdapter` contract and migrating all four existing providers (`garmin`, `carelink`, `dexcom`, `tandem`) onto it is the architectural foundation that eliminates copy-paste integration boilerplate.

**Independent Test**: Register a synthetic test provider adapter in `ProviderRegistry` in an automated test (implementing `manifest`, `connect`, `status`, `sync`, `disconnect`, and optional `detect_csv`/`parse_csv`), verify it appears automatically in `GET /api/providers`, responds cleanly to `POST /api/providers/{id}/connect`, `POST /api/providers/{id}/sync`, `POST /api/providers/{id}/disconnect`, and auto-detects CSVs in `POST /api/telemetry/import` with zero changes to `main.py` or `db.py`.

**Acceptance Scenarios**:

1. **Given** the four existing providers (`garmin`, `carelink`, `dexcom`, `tandem`), **When** inspecting `backend/telemetry/providers/`, **Then** each provider lives in its own uniform sub-package (`adapter.py`, `client.py` / `parser.py`, `normalizer.py`) implementing the shared `ProviderAdapter` base class and registering via `ProviderRegistry`.
2. **Given** a new provider implementing `ProviderAdapter`, **When** registered in `ProviderRegistry`, **Then** it is immediately discoverable via `GET /api/providers`, executable through the generic `/api/providers/{provider_id}/*` endpoints, and eligible for CSV auto-detection without editing `backend/main.py`, `backend/analytics/db.py`, or frontend shell components.
3. **Given** `backend/carelink_client2.py` previously sat at the backend root, **When** moved into `backend/telemetry/providers/carelink/client.py`, **Then** a lightweight compatibility shim remains (if imported by legacy scripts/tests) so zero existing imports break.

---

### User Story 2 - Generic Provider Connection Persistence & Unified Session Expiry Lifecycle (Priority: P1)

As a user connecting multiple wearable or diabetes devices, I want every cloud provider (`garmin`, `carelink`, `dexcom`, and any future provider) to share the same connection status, session-expiration tracking, token cleanup, and reconnect lifecycle stored in a normalized `provider_connections` table, so that CareLink and Dexcom automatically inherit the same reliable `401` expiry detection and reconnect behavior recently built for Garmin.

**Why this priority**: Currently only Garmin tracks `.session_expired` and cleans up stale tokens; CareLink and Dexcom still lack persistent expired-session reporting, and `user_settings` hardcodes per-provider columns.

**Independent Test**: Simulate an upstream `401` / auth failure during CareLink sync or Dexcom sync; verify the API returns `401`, updates `provider_connections` status to `"expired"`, reports `"expired"` in `GET /api/providers`, wipes stale tokens cleanly on disconnect/reconnect, and flips back to `"connected"` upon re-authentication — while preserving legacy `user_settings` fields (`garmin_email`, `carelink_email`, `dexcom_username`, `dexcom_region`) for 100% backward compatibility.

**Acceptance Scenarios**:

1. **Given** a user connects any cloud provider (`garmin`, `carelink`, `dexcom`), **When** authentication succeeds, **Then** a tenant-isolated row in `provider_connections` (`user_sub`, `provider_id`, `status="connected"`, `account_label`, `config_json`, `last_sync_at`, `session_expired_at`, `error_message`) is persisted and mirrored to legacy `user_settings` fields for existing callers.
2. **Given** any connected cloud provider encounters an upstream authentication/session-expiry error during sync, **When** the error occurs, **Then** the provider returns `HTTP 401`, marks its `provider_connections` row as `status="expired"` with `session_expired_at`, and exposes that state uniformly in `GET /api/providers`.
3. **Given** a user reconnects or disconnects any cloud provider, **When** the action completes, **Then** stale local token files are cleanly wiped before fresh auth (or deleted on disconnect) and `provider_connections` transitions cleanly to `"connected"` or `"disconnected"`.
4. **Given** `glycemic_events` and `activity_epochs` persistence in `db.py`, **When** a newly registered provider writes normalized events, **Then** `db.py` accepts any registered `provider_id` (or `"manual"`) instead of rejecting unknown providers via a hardcoded tuple allowlist.

---

### User Story 3 - Manifest-Driven Frontend Sync, Settings & Import UI (Priority: P2)

As a user managing connections in the Dual-Mode Walkies UI, I want the Sync Drawer, Settings Integrations panel, global session-expired alerts, and CSV Import format picker to render dynamically from `GET /api/providers`, so that all providers share identical polished status badges, expiry alerts, and 1-click **Reconnect** flows — and any future provider appears automatically in the UI without hand-coding new tabs or sync buttons.

**Why this priority**: Keeping provider metadata driven from the backend manifest removes duplicated Garmin/CareLink/Dexcom state across `App.jsx`, `SyncDrawer.jsx`, `UserSettings.jsx`, and `UploadForm.jsx`.

**Independent Test**: Load the app and verify `SyncDrawer`, Settings `Integrations`, top session-expiry banner, and `ImportDrawer` (`+ Import CGM CSV`) render all 4 providers (`Garmin Connect`, `Medtronic CareLink`, `Dexcom Share / Clarity`, `Tandem t:connect`) from `GET /api/providers`; trigger a mocked `401` on CareLink or Dexcom and verify the generic `Session Expired` badge and 1-click `Reconnect` CTA work identically to Garmin.

**Acceptance Scenarios**:

1. **Given** an authenticated user opens the header **Sync** drawer, **When** rendered, **Then** all sync-capable providers from `GET /api/providers` display dynamically with uniform `Connected` / `Session Expired` / `Disconnected` pills, `Sync`, `Reconnect`, or `Connect` actions, and `Sync All` syncing all healthy connected providers.
2. **Given** a user opens **Settings → Integrations**, **When** rendered, **Then** each cloud provider renders from its manifest `auth_flow` (`credentials_mfa`, `token_upload`, `credentials_region`) with consistent Connect, Reconnect, Disconnect, and provider-specific options (e.g., Garmin auto-fetch lookback).
3. **Given** any connected provider enters `status === "expired"`, **When** the user browses the app, **Then** a concise top alert banner lists the expired provider(s) with a 1-click **Reconnect** button jumping directly to that provider's reconnect form.
4. **Given** a user opens **Lifestyle → + Import CGM CSV**, **When** rendered, **Then** the CSV format dropdown populates dynamically from all registered providers advertising the `csv_import` capability (plus `Auto-Detect`).

---

### User Story 4 - Zero-Regression Backward Compatibility & Comprehensive Contract Tests (Priority: P1)

As a developer relying on existing API endpoints and the 108-test backend suite, I want all existing legacy provider routes (`/api/garmin/*`, `/api/carelink/*`, `/api/dexcom/*`, `/api/telemetry/import`) and `GET/POST /api/user/settings` fields to remain 100% backward-compatible thin facades over the new provider registry, so that zero existing clients or tests break during or after refactoring.

**Why this priority**: Maintaining strict backward compatibility ensures safe incremental rollout and clean reviewability.

**Independent Test**: Execute the entire existing backend test suite (`uv run --directory backend pytest -v`) plus new modular provider contract tests; confirm 100% pass rate with zero broken legacy routes, zero Ruff errors, zero ESLint errors, and a clean Vite production build.

**Acceptance Scenarios**:

1. **Given** existing tests and clients calling `/api/garmin/login`, `/api/garmin/sync`, `/api/garmin/activities`, `/api/garmin/activities/import`, `/api/garmin/auto-fetch`, `/api/garmin/coverage`, `/api/carelink/upload-token`, `/api/carelink/sync`, `/api/dexcom/login`, `/api/dexcom/sync`, and `/api/telemetry/import`, **When** invoked, **Then** every route delegates cleanly to the modular provider adapter/service and returns its documented response shape.
2. **Given** `backend/main.py` previously held ~1,100 lines of inline provider logic, **When** refactored, **Then** provider-specific code lives cleanly inside `backend/telemetry/providers/` and `backend/telemetry/providers/router.py`, significantly shrinking `main.py`.

---

### Edge Cases

- **Tenant Isolation**: Every `provider_connections` query, tokenstore directory (`{DATA_DIR}/{user_sub}/.<provider>/`), and sync/import operation MUST be strictly scoped by `user_sub`. Never share provider sessions or auth attempt state across tenants.
- **CSV-Only Providers (`tandem`)**: Calling `POST /api/providers/tandem/connect` or `/sync` MUST return a clean `400` stating the provider supports CSV file import only, and CSV-only providers MUST NOT appear as cloud-sync cards in `SyncDrawer`.
- **Unknown Provider ID**: Calling `/api/providers/{unknown_id}/*` MUST return `HTTP 404` with a clear error message.
- **Existing Users Migrating Seamlessly**: Existing rows in `user_settings` (`garmin_email`, `carelink_email`, `dexcom_username`, `dexcom_region`) MUST be automatically backfilled/projected into `provider_connections` on first read or startup migration so existing users never lose their connected state.
- **Garmin MFA Flow**: Multi-step credential + MFA authentication (`status: "mfa_required"`) MUST work identically through both `POST /api/providers/garmin/connect` and legacy `POST /api/garmin/login`.
- **No Clinical / Analytics Regression**: Zero changes to `ANALYTICS_VERSION`, glucose unit conversion (`1 mmol/L = 18.0182 mg/dL`), `%HRR` math, or daily/walk analytics formulas.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The backend MUST define a canonical provider abstraction in `backend/telemetry/providers/base.py` (`ProviderAdapter` ABC, `ProviderManifest`, `ProviderCapability`, `AuthFlowType`, `ConnectionStatus`, `SyncResult`, `CsvImportResult`, `ProviderAuthError`, `ProviderRateLimitError`) and a central `ProviderRegistry` in `backend/telemetry/providers/registry.py`.
- **FR-002**: Every existing integration MUST be organized into a uniform sub-package under `backend/telemetry/providers/`:
  - `providers/garmin/` (`adapter.py`, `client.py`, `epochs.py` or re-exported helpers)
  - `providers/carelink/` (`adapter.py`, `client.py`, `normalizer.py`)
  - `providers/dexcom/` (`adapter.py`, `client.py`, `normalizer.py`)
  - `providers/tandem/` (`adapter.py`, `parser.py`)
  with thin backward-compatible re-exports in legacy module paths (`backend/carelink_client2.py`, `backend/telemetry/garmin_epochs.py`, `backend/telemetry/carelink_normalizer.py`, `backend/telemetry/dexcom_client.py`, `backend/telemetry/tandem_parser.py`).
- **FR-003**: The backend MUST add a normalized `provider_connections` table in `backend/analytics/db.py` (`user_sub`, `provider_id`, `status`, `account_label`, `config_json`, `last_sync_at`, `session_expired_at`, `error_message`, `updated_at`) with CRUD helpers and automatic bidirectional compatibility with legacy `user_settings` provider columns.
- **FR-004**: `backend/analytics/db.py` MUST validate `source_provider` dynamically against registered providers (plus `"manual"`) instead of a hardcoded tuple allowlist.
- **FR-005**: The backend MUST expose a generic provider router (`backend/telemetry/providers/router.py`) mounted in `backend/main.py`:
  - `GET /api/providers` — list all registered provider manifests enriched with the authenticated user's connection status (`connected` | `expired` | `disconnected`), `account_label`, `last_sync_at`, `session_expired_at`, and non-secret `config`.
  - `POST /api/providers/{provider_id}/connect` — connect or reconnect a provider (supporting JSON credentials/MFA/region or multipart token file upload).
  - `POST /api/providers/{provider_id}/sync` — trigger date-range sync for a connected provider with unified `401` expiry detection and `429` rate-limit handling.
  - `POST /api/providers/{provider_id}/disconnect` — disconnect provider, delete cached tokens on disk, and reset `provider_connections` status to `disconnected`.
- **FR-006**: All existing provider endpoints (`/api/garmin/*`, `/api/carelink/*`, `/api/dexcom/*`, `/api/telemetry/import`) MUST remain operational with identical request/response contracts by delegating to the registered provider adapters.
- **FR-007**: Multi-provider CSV auto-detection (`POST /api/telemetry/import`) MUST iterate over registered providers advertising `csv_import` capability (`detect_csv` / `parse_csv`) instead of hardcoding `if provider == "carelink" ... elif provider == "dexcom" ...`.
- **FR-008**: The frontend MUST consume `GET /api/providers` to dynamically drive `SyncDrawer.jsx`, `UserSettings.jsx` (unified **Integrations** tab with dynamic auth forms for `credentials_mfa`, `token_upload`, and `credentials_region`), top-level session-expired warning banners in `App.jsx`, and the CSV provider dropdown in `UploadForm.jsx`.
- **FR-009**: All changes MUST pass `uv run --directory backend pytest -v` (including new modular provider registry, lifecycle, and synthetic-plugin tests), `uv run --project backend --group dev ruff check backend/`, `npm --prefix frontend run lint`, and `npm --prefix frontend run build`.

### Key Entities

- **ProviderManifest**: Static descriptor `{ id, display_name, category: "wearable" | "cgm" | "pump" | "hybrid", description, auth_flow: "credentials_mfa" | "token_upload" | "credentials_region" | "credentials" | "csv_only", capabilities: list[str], supports_date_range: bool, csv_format_label?: str, regions?: list[{value, label}] }`.
- **ProviderConnection** (DB table `provider_connections`): Tenant-scoped record `{ user_sub, provider_id, status: "disconnected" | "connected" | "expired", account_label, config_json, last_sync_at, session_expired_at, error_message, updated_at }`.
- **ProviderAdapter** (Python ABC): Uniform interface implementing `manifest`, `get_status()`, `connect()`, `disconnect()`, `sync()`, and optional `detect_csv()` / `parse_csv()` / `list_activities()` / `import_activity()`.

## Success Criteria *(mandatory)*

- **SC-001**: All 4 existing providers (`garmin`, `carelink`, `dexcom`, `tandem`) live under `backend/telemetry/providers/<id>/` with a consistent module layout and implement `ProviderAdapter`.
- **SC-002**: An automated test proves that registering a brand-new mock `ProviderAdapter` enables `GET /api/providers`, `POST /api/providers/{id}/connect`, `POST /api/providers/{id}/sync`, `POST /api/providers/{id}/disconnect`, `401` expiry persistence, and CSV auto-detection in `/api/telemetry/import` with **zero** edits to `main.py`, `db.py`, or `router.py`.
- **SC-003**: CareLink and Dexcom now report persistent `expired` session status on upstream `401` and support 1-click reconnect in `SyncDrawer` and `UserSettings`, matching Garmin.
- **SC-004**: 100% of existing backend tests (108+) plus new provider architecture tests pass, Ruff passes with 0 errors, ESLint passes with 0 errors, and Vite production build succeeds cleanly.
- **SC-005**: Adding a future integration is documented in a concise developer guide (`AGENTS.md` / `CLAUDE.md`) showing the exact 3-step template.

## Assumptions

- OAuth2 redirect flows (e.g., Strava, Fitbit, Withings) are not implemented yet in this PR, but `auth_flow` and `ProviderAdapter` are designed cleanly so an `"oauth2"` flow can be added later without breaking the contract.
- Legacy `user_settings` provider columns (`garmin_email`, `carelink_email`, `dexcom_username`, `dexcom_region`) remain in place and synchronized with `provider_connections` for full backward compatibility with existing tests and API consumers.
