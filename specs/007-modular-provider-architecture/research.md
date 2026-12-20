# Phase 0 Research: Modular Provider Integration Architecture

**Feature Branch**: `007-modular-provider-architecture`  
**Date**: 2026-12-20

## 1. Architectural Pattern: Plugin Adapter + Registry with Context Injection

### Decision
Introduce a clean `backend/telemetry/providers/` package built around:
1. **`ProviderAdapter` ABC (`base.py`)**: Every input source implements a common class with a static `manifest` (`ProviderManifest`) and uniform lifecycle methods (`connect`, `disconnect`, `get_status`, `sync`, plus optional `detect_csv` / `parse_csv` and `list_activities` / `import_activity`).
2. **`ProviderContext` (`base.py`)**: A lightweight dataclass injected by the FastAPI layer containing tenant-scoped runtime collaborators (`user_sub`, `data_root`, `settings`, callbacks for walk overlay attachment and daily analytics recomputation).
3. **`ProviderRegistry` (`registry.py`)**: Singleton registry mapping `provider_id -> ProviderAdapter` with capability queries (`list_by_capability("csv_import")`, `list_syncable()`, `is_registered(provider_id)`).
4. **Generic FastAPI Router (`router.py`)**: Exposes `/api/providers`, `/api/providers/{provider_id}/connect`, `/api/providers/{provider_id}/sync`, `/api/providers/{provider_id}/disconnect` while legacy `/api/garmin/*`, `/api/carelink/*`, `/api/dexcom/*`, and `/api/telemetry/import` routes delegate cleanly to the exact same adapter methods.

### Rationale
- **Breaks circular imports**: Today, `main.py` imports helpers from `telemetry/`, while those helpers need `_user_data_dir`, `_iter_walk_dirs`, `_get_walk_analysis_data`, etc. Passing a typed `ProviderContext` eliminates circular imports and makes every adapter trivially unit-testable in isolation.
- **Zero-touch extensibility**: Adding a future integration (e.g., Strava, LibreLinkUp, Nightscout, Apple Health) requires only:
  1. Creating `backend/telemetry/providers/<id>/` (`adapter.py`, `client.py`, `normalizer.py`)
  2. Calling `registry.register(MyProviderAdapter())` in `providers/__init__.py`
  3. Adding unit tests with mocked upstream calls.
  Zero edits to `main.py`, `db.py`, `router.py`, `SyncDrawer.jsx`, `UserSettings.jsx`, or `UploadForm.jsx`!

### Alternatives Considered
- **Dynamic `importlib` filesystem discovery**: Rejected — explicit registration in `providers/__init__.py` is 1 line, deterministic, type-checker friendly, and works identically in Docker/PyInstaller/test environments.
- **Replacing legacy `/api/garmin/*` routes immediately**: Rejected — would break existing frontend bookmarks and 108 backend tests; delegating legacy routes to the new adapters gives 100% backward compatibility with minimal code.

---

## 2. Persistence Strategy: Normalized `provider_connections` Table with Legacy Sync

### Decision
Add a `provider_connections` table in `backend/analytics/db.py` keyed by `(user_sub, provider_id)`:
- Stores `status` (`"disconnected" | "connected" | "expired"`), `account_label`, `config_json`, `last_sync_at`, `session_expired_at`, `error_message`, and `updated_at`.
- Backfill/project existing `user_settings` columns (`garmin_email`, `carelink_email`, `dexcom_username`, `dexcom_region`) lazily on read/startup so existing users immediately have valid rows without destructive schema drops.
- Keep `user_settings` mirrored on connect/disconnect so existing `GET/POST /api/user/settings` consumers and tests stay 100% green.
- Replace the hardcoded `if provider not in ("carelink", "dexcom", "tandem", "manual"):` check in `upsert_glycemic_events()` with a dynamic check allowing any non-empty alphanumeric/underscore provider slug (or registered provider ID + `"manual"`).

### Rationale
- Every cloud provider (`garmin`, `carelink`, `dexcom`, and future providers) immediately gains persistent `session_expired_at` tracking, uniform `status` reporting, and per-provider metadata storage without schema migrations for each new provider.

---

## 3. Frontend Dynamic Manifest Pattern

### Decision
Fetch `GET /api/providers` on login (alongside `GET /api/user/settings`) and store `providers` in `App.jsx`:
- **`SyncDrawer.jsx`**: Iterates over `providers.filter(p => p.capabilities.includes('cloud_sync'))`, rendering uniform `Connected` / `Session Expired` / `Disconnected` pills, `Sync`, `Reconnect`, and `Connect` actions, plus `Sync All` across healthy connected providers.
- **`UserSettings.jsx`**: Consolidates individual provider tabs (`Garmin Sync`, `CareLink Sync`, `Dexcom Sync`) into a unified **`Integrations`** tab (while keeping deep-linking by `initialTab="garmin"|"carelink"|"dexcom"|"integrations"` working seamlessly!) that renders a reusable `ProviderIntegrationCard` driven by `provider.auth_flow`:
  - `credentials_mfa` (Garmin + optional auto-fetch lookback settings)
  - `token_upload` (CareLink JSON upload)
  - `credentials_region` (Dexcom Share US/OUS)
  - `credentials` (generic email/username + password for future providers)
- **`App.jsx` top banner**: Displays an alert banner whenever *any* provider has `status === 'expired'`, with a 1-click **Reconnect** button for each expired provider.
- **`UploadForm.jsx` (Lifestyle CSV import)**: Populates the source format `<select>` dynamically from `providers.filter(p => p.capabilities.includes('csv_import'))` plus `Auto-Detect`.

---

## 4. Clinical & Scientific Literature Gate (Constitution Principle VII)

This feature is strictly a **software architecture and integration-layer refactor**. It introduces **zero new physiological, glycemic, or pharmacokinetic formulas** and makes **zero changes** to `ANALYTICS_VERSION`, canonical `mmol/L` conversion (`1 mmol/L = 18.0182 mg/dL`), `%HRR` zones, or clinical guidance rules.
